# Design Document

## Overview

`pipeline-hardening` completes the repository as a **Real-Time Feature Engineering & Online Inference Pipeline**. The AWS path remains one provisioned Kinesis shard, one Lambda consumer, DynamoDB minute buckets as a **lightweight DynamoDB-backed online feature store**, an SQS dead-letter queue, an S3 model bucket, CloudWatch alarms, and a separately hosted FastAPI process. A second deployment profile runs the existing in-memory backend as a bounded, ephemeral public demo on Render Free.

The implementation is intentionally small enough for the Kiroween deadline. It reuses the existing minute-bucket and single-shard watermark architecture, adds narrow pure helpers around it, and verifies AWS behavior from synthesized templates and strict fakes. It does not add a database to Render, exact second-level storage, a multi-shard protocol, model calibration, or mypy. AWS deployment, benchmark evidence, Render account connection, cold-start acceptance, generated URL publication, GitHub Homepage changes, Devpost changes, and teardown remain manual actions. No code or test fabricates completion of those actions. (Requirements 1–23)

### Scope and constraints

- `shared/features.py` remains the source of truth for `USER_ID_PATTERN`, the 128-character user-ID limit, absolute event validation, bucket boundaries, fixed-window aggregation, and `MODEL_FEATURES`. Lambda alone adds the processing-time future-skew check because that rule depends on stream ingress time. (Requirements 11, 14.1–14.3, 15)
- Serving always uses a five-minute model window and a 600-second label horizon. The public result is `conversion_score`, a relative first-purchase propensity score on synthetic data, never a calibrated probability. (Requirements 8, 9.11, 9.15–9.16, 17, 18)
- The DynamoDB query and application filter use the inclusive minute range from `(query_time - 300) // 60` through `query_time // 60`. This can include at most 59 seconds of older events from the oldest minute. DynamoDB TTL remains asynchronous one-hour cleanup, not a correctness boundary. (Requirements 9.14, 15)
- The AWS stream is exactly one provisioned shard. Sequence watermarks are 129-character, shard-scoped decimal strings. Existing demo tables are deleted and recreated; no mixed-width migration is attempted. (Requirements 13, 16)
- The Render service has one process and one Uvicorn worker so all visitors observe one coherent in-memory state. Render sleep, restart, and redeploy resets are intentional and visible. (Requirements 19, 21, 22)
- Functional, infrastructure, property, documentation, and training tests remain offline. Only the separate dependency-audit CI gate may query an advisory service. (Requirements 6.5, 8.7, 10, 23.8–23.12)
- `RESULTS.md` is absent until one authorized AWS benchmark creates it. Implementation and tests never create a repository-root placeholder or invent performance values. (Requirements 4–7)
- `notes/` remains optional because it is locally excluded. Tests update and scan it when present but pass in a clean checkout where it is absent. The public spec set, including this design and the reviewed task plan, must be tracked. (Requirements 6, 9.7–9.8, 9.17)

### Research findings

- Render reads a root `render.yaml`, supports `runtime: docker`, `plan: free`, `healthCheckPath`, and literal non-secret `envVars`. A Docker service uses the Dockerfile `CMD` when `dockerCommand` is omitted. [Render Blueprint YAML reference](https://render.com/docs/blueprint-spec). (Requirement 19)
- A Render web process must bind to `0.0.0.0` and should use the supplied `PORT`. Free web services may spin down after inactivity, can restart at any time, have an ephemeral filesystem, and do not support persistent disks. [Render web services](https://render.com/docs/web-services), [Render Free limitations](https://render.com/docs/free). These facts make a single explicitly ephemeral in-memory demo the simplest honest deployment. (Requirements 19, 21, 22)
- DynamoDB supports an inclusive `BETWEEN` sort-key condition. Query reads only matching primary-key items, whereas Scan reads the table; `Limit` bounds evaluated items. [DynamoDB key conditions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.KeyConditionExpressions.html), [DynamoDB Query API](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Query.html). The prediction path therefore uses `BETWEEN` and the readiness probe uses one non-mutating `Query`, never `Scan`. (Requirements 15.2–15.4, 20.4)
- Botocore clients default to long connection and read timeouts, so readiness needs explicit short timeouts and one total attempt. [Botocore client configuration](https://docs.aws.amazon.com/botocore/latest/reference/config.html). (Requirement 20.4)
- S3 cannot delete a non-empty versioned bucket. CDK's auto-delete custom resource removes versions and delete markers before deletion, avoiding a bespoke teardown implementation. [S3 DeleteBucket](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html), [deleting object versions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html), [CDK bucket auto-delete](https://docs.aws.amazon.com/cdk/api/v2/docs/aws-cdk-lib.aws_s3.mixins.BucketAutoDeleteObjects.html). (Requirement 1)
- CloudWatch alarms can publish to SNS, and cross-service grants should restrict the source account. The topic policy can use the deployment account without creating an alarm/topic dependency cycle. [CloudWatch alarm notifications](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/Notify_Users_Alarm_Changes.html), [AWS confused-deputy guidance](https://docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html). (Requirement 2)
- For a Kinesis partial-batch response, Lambda resumes from the lowest reported sequence number and redelivers that record and all later records. [Lambda Kinesis partial-batch behavior](https://docs.aws.amazon.com/lambda/latest/dg/services-kinesis-batchfailurereporting.html). The replay oracle must model that behavior. (Requirement 13)
- Kinesis documents sequence numbers with `0|([1-9]\d{0,128})`, so the widest value has 129 digits and sequence padding must use width 129. [Kinesis record API](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_Record.html). (Requirement 16)
- SQS rejects characters outside its documented Unicode ranges. Although the current service quota can be larger, the requirements intentionally retain a conservative 262,144-byte final-body limit. [SQS message quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html). ASCII JSON plus a 4,096-code-point and 16,384-UTF-8-byte preview cap keeps the normal envelope far below that limit. (Requirements 10.5, 14.11–14.16)
- pip constraints restrict versions without causing packages to be installed and can be reused across installations. [pip constraints files](https://pip.pypa.io/en/stable/user_guide/#constraints-files). One hash-free `constraints.txt` is therefore simpler and more portable than platform-specific lock files for the Python 3.11/3.12 matrix. (Requirement 23.1–23.4)
- Starlette 0.37.2 removed the deprecated `app` argument passed by `TestClient` to HTTPX. [Starlette change](https://github.com/encode/starlette/pull/2526), [FastAPI discussion of the warning](https://github.com/fastapi/fastapi/discussions/11183). A compatible FastAPI/Starlette floor and a warning regression test resolve the existing warning instead of hiding it. (Requirement 23.5)
- Ruff supports a pass/fail `check` gate, coverage.py supports source-scoped line measurement and a failure threshold, and pip-audit exits non-zero while identifying packages and advisories when known vulnerabilities are found. [Ruff integrations](https://docs.astral.sh/ruff/integrations), [coverage.py](https://coverage.readthedocs.io/), [pip-audit](https://github.com/pypa/pip-audit). (Requirements 23.6–23.9)
- Hypothesis supports deterministic generation, explicit example counts, and disabled deadlines. [Hypothesis settings](https://hypothesis.readthedocs.io/en/latest/settings.html). (Requirement 10)

Content from linked sources is paraphrased for compliance with licensing restrictions.

### Key design decisions

| ID | Decision | Rationale | Requirements |
| --- | --- | --- | --- |
| D1 | Use CDK `auto_delete_objects=True` on the existing versioned model bucket and retain `RemovalPolicy.DESTROY`. | It is the smallest reviewed way to delete all versions and markers. | 1 |
| D2 | Create one unencrypted SNS standard topic, TLS-only policy, account-scoped CloudWatch grant, optional context email, actions on all alarms, and an ARN output. | This satisfies notification needs without a new KMS key; any future encryption must use the required customer-managed key policy. | 2 |
| D3 | Walk every required identity and resource policy in both context variants. | The current IAM-only scan misses generated S3, SQS, and SNS policies. | 3 |
| D4 | Keep report rendering/extraction pure in `scripts/benchmark_report.py` and perform atomic replacement only after load-test success. | It makes canonical evidence testable without AWS and protects an existing report. | 4–7 |
| D5 | Regenerate the bundled model once from the default run and add nested schema-versioned metadata. Derive `model_version` from canonical model content rather than wall-clock time. | Parameters, metadata, metrics, and serving assumptions become reproducible while the scorer stays dependency-free. | 8, 17, 18 |
| D6 | Put shared absolute validation and query/window logic in `shared/features.py`; inject a clock into stream ingress for the additional five-minute future bound. | Pure schema validation stays reusable while processing-time policy remains explicit. | 11, 14, 15 |
| D7 | Query DynamoDB with `user_id = ... AND window_min BETWEEN lower AND upper`, `Limit=6`, and no pagination. | The inclusive fixed range can contain only six distinct minute keys and excludes future minutes at the storage boundary. | 15.1–15.4 |
| D8 | Change `SEQ_WIDTH` to 129, reject non-ASCII-decimal or over-width input, enforce one shard in the CDK constructor, and require table recreation. | It fixes lexical ordering for the documented width without introducing a deadline-risky migration or reshard protocol. | 13.7–13.10, 16 |
| D9 | Use compact ASCII JSON with SHA-256 of the complete diagnostic input and a preview capped by both 4,096 code points and 16,384 UTF-8 bytes. | Worst-case JSON escaping remains well below 256 KiB; no complete oversized payload is retained. | 14.7–14.20 |
| D10 | Add a root Render Blueprint and start the container through a Python launcher that validates `PORT` and runs one worker. | Python avoids shell-specific expansion and one worker preserves coherent in-memory state. | 19 |
| D11 | Make `/health` an exact compatibility alias of readiness; keep `/health/live` dependency-free and make readiness use mode-specific non-mutating checks. | Status semantics remain unambiguous for Render and operators. | 20 |
| D12 | Make `LocalKinesisPipeline` own its clock, lock, RNG, table, archive, DLQ, counters, limiter, and metadata; call a dependency-injected stream processor instead of swapping Lambda module globals. | This bounds state and avoids practical cross-pipeline races in tests and the one-worker demo. | 10.12, 21 |
| D13 | Use one process-global token bucket per local pipeline, capacity 60 and refill period 60 seconds by default, across all mutation routes only. | It provides a simple shared abuse bound while reads and health remain available. | 21.12–21.17 |
| D14 | Use one hash-free `constraints.txt` with compatible ranges, synchronized direct declarations, and the same `-c` install path locally, in Docker, and in CI. | It is cross-platform and maintainable under the deadline. | 23.1–23.5 |
| D15 | Run Ruff, first-party line coverage at 80%, a separate network-using pip-audit gate, a one-off Docker build, and the full offline matrix. | Each required quality signal fails CI independently; no watcher or service startup is needed. | 23.6–23.13 |
| D16 | Keep account and publication operations in explicit README runbooks only. | Tests can verify instructions but cannot claim deployment, acceptance, benchmark, metadata edits, or teardown occurred. | 7, 22 |

## Architecture

### System context

```mermaid
flowchart LR
    Visitor[Public demo visitor] --> Render[Render Free: one Docker process]
    Render --> API[FastAPI, one Uvicorn worker]
    API --> Local[Bounded in-memory pipeline]
    API --> Model[Validated JSON model]

    Producer[AWS event producer] --> KDS[One-shard Kinesis]
    KDS --> Consumer[Lambda stream consumer]
    Consumer --> DDB[(DynamoDB minute buckets)]
    Consumer --> DLQ[(SQS DLQ, 14 days)]
    AwsApi[Separately hosted AWS-mode API] --> DDB
    AwsApi --> Model
    Alarms[CloudWatch alarms] --> Topic[SNS alarm topic]
    Topic -. confirmed email .-> Operator[Authorized operator]

    Operator -->|manual deploy / benchmark / destroy| AWS[AWS account]
    Operator -->|manual Blueprint deploy / URL acceptance| Render
    Load[load_test.py] --> KDS
    Load --> AwsApi
    Load -->|atomic after success| Results[RESULTS.md]

    CI[Offline CI matrix] --> Tests[pytest + Hypothesis + templates]
    CI --> Quality[Ruff + coverage]
    CI --> DockerBuild[Docker build only]
    Audit[pip-audit job] --> Advisory[Advisory service]
```

The Render and AWS API profiles share application, feature, and model code but not state. Render always selects Local Mode and never receives AWS resource configuration. The AWS-mode API host remains an operator choice outside this feature. (Requirements 9.9–9.16, 19–22)

### Runtime profiles

| Concern | Render public demo | AWS mode |
| --- | --- | --- |
| Data backend | One bounded in-process `LocalKinesisPipeline` | Operator-provided DynamoDB table |
| Ingestion | Demo mutation endpoints call the dependency-injected stream processor | Kinesis invokes Lambda |
| Persistence | None; restart, sleep, and redeploy reset state | DynamoDB buckets; S3 model artifact |
| Workers | Exactly one Uvicorn worker | Operator-controlled, stateless API workers are allowed |
| Readiness | Model metadata plus non-mutating local backend check | Model metadata plus one bounded DynamoDB Query |
| Mutation endpoints | Enabled; globally rate-limited | Hidden unless explicitly enabled with stream configuration; reset always hidden |
| Public data | Fixed fake seed and visitor-created fake examples only | Operator responsibility; not hosted on Render by this feature |

### Container and Render startup

```mermaid
sequenceDiagram
    participant R as Render
    participant D as Docker CMD
    participant L as scripts/start_api.py
    participant U as Uvicorn
    participant A as FastAPI lifespan

    R->>D: Start non-root container with PORT
    D->>L: python scripts/start_api.py
    L->>L: Parse decimal PORT or default 8000; require 1..65535
    L->>U: host=0.0.0.0, port=validated, workers=1
    U->>A: Load model and validate metadata
    A->>A: Validate local capacities and limiter configuration
    A->>A: Construct one pipeline and apply seed once
    R->>A: GET /health/ready
    A-->>R: 200 ready or stable 503 error
```

The root `render.yaml` contains exactly one service with `type: web`, `runtime: docker`, `plan: free`, the root Dockerfile, and `healthCheckPath: /health/ready`. Its only application settings are non-secret literals: `LOCAL_MODE=true`, `LOCAL_SEED_DEMO=true`, `PUBLIC_DEMO=true`, and `DEMO_SEED=7`. It declares no URL, account ID, email, secret, disk, database, or second service. `PORT` is supplied by Render rather than committed. Changing only `plan` upgrades the same image to an always-on service. (Requirements 19.1–19.6)

The Dockerfile copies `constraints.txt` and runtime requirements before installation, copies `scripts/start_api.py`, keeps the existing non-root user, and uses `CMD ["python", "scripts/start_api.py"]`. Its Docker `HEALTHCHECK` runs Python that reads the same validated `PORT` default and requests `/health/ready`, so it does not hard-code Render's port. The launcher passes `workers=1` explicitly. Offline structure tests parse YAML, Dockerfile instructions, and the launcher's AST/constants rather than starting a server. (Requirements 19.7–19.10, 23.3, 23.11)

### Routing and health flow

```mermaid
flowchart TD
    Root[GET /] -->|307 Location: /dashboard| Dash[Dashboard]
    Live[GET /health/live] --> Process{Request process serving?}
    Process -->|yes; no model/backend call| Live200[200 live]
    Ready[GET /health/ready or /health] --> ModelCheck{Metadata compatible?}
    ModelCheck -->|no| E503[503 service_not_ready]
    ModelCheck -->|yes, local| LocalCheck[Non-mutating pipeline readiness]
    ModelCheck -->|yes, AWS| DdbCheck[One Query, fixed key, Limit 1, no pagination, short timeout, one attempt]
    LocalCheck -->|ok| Ready200[200 same public readiness body]
    DdbCheck -->|ok| Ready200
    LocalCheck -->|fail| E503
    DdbCheck -->|fail| Log[Structured server exception log] --> E503
```

`GET /health` calls the same readiness function as `GET /health/ready`; status code and body are identical, not merely similar. Liveness never dereferences the model, table, pipeline, or SDK. Startup normally prevents an incompatible model from serving at all; the readiness model check also makes injected test state and post-start corruption fail closed. (Requirements 18.9–18.10, 20)

### Prediction and fixed-window flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Prediction API
    participant V as Shared user/lookback validation
    participant D as DynamoDB or local table
    participant F as Feature builder
    participant M as Model scorer

    C->>A: GET /predict/{user_id}?lookback_minutes=5
    A->>V: Validate USER_ID_PATTERN and lookback == 5
    alt invalid
        V-->>C: 422 before backend query
    else valid
        A->>A: Capture Query_Time once
        A->>A: lower=(t-300)//60, upper=t//60
        A->>D: user_id equality AND window_min BETWEEN lower AND upper, Limit=6
        D-->>A: At most six minute buckets
        A->>F: Merge only inclusive active minutes
        F->>M: Fixed MODEL_FEATURES vector; recency clamped 0..300
        M-->>C: conversion_score + Window_Metadata + features
    end
```

The minute-key filter, not TTL, excludes old and future buckets. The feature builder repeats the same active-minute predicate as defense in depth and to keep local/fake inputs correct. It intentionally includes the whole oldest minute, creating the documented 0–59-second overcount. (Requirements 15, 18)

### Ingestion, poison isolation, and replay

```mermaid
sequenceDiagram
    participant K as Kinesis/Lambda delivery
    participant C as process_batch
    participant V as shared.features
    participant Q as SQS DLQ
    participant D as DynamoDB

    K->>C: Ordered records; capture Processing_Time once
    loop each record
        C->>C: Strict base64 decode; choose complete digest input
        C->>C: UTF-8 and JSON parse
        C->>V: Absolute schema validation
        C->>C: Reject timestamp > Processing_Time + 300
        alt poison
            C->>C: Sanitize reason; SHA-256 complete input; bounded preview
            C->>Q: ASCII JSON envelope <=262144 bytes
            alt send fails
                C->>C: Mark sequence failed
            end
        else valid
            C->>C: Retain sequence and event-time bucket
        end
    end
    C->>C: Aggregate valid events by user/minute
    loop each bucket
        C->>D: Conditional ADD with 129-digit watermark
        alt conflict
            C->>D: Consistent read watermark
            C->>D: Apply only later current-batch records
        else write failure
            C->>C: Mark this bucket's current-batch sequences
        end
    end
    C-->>K: Unique failed sequences in batch order
```

`lambda_handler` becomes a thin AWS dependency wrapper around `process_batch(event, table, sqs, dlq_url, clock)`. The local pipeline invokes `process_batch` directly instead of temporarily replacing Lambda module globals. Late events have no lower ingress rejection; they update their event-time bucket and may or may not fall inside a later serving query. (Requirements 11–16, 21.16)

### Demo mutation and reset flow

```mermaid
sequenceDiagram
    participant C as Demo client
    participant A as Demo endpoint
    participant L as Shared token bucket
    participant P as LocalKinesisPipeline

    C->>A: POST mutation
    A->>A: FastAPI validates path/query/body
    A->>L: Consume one token at injected clock time
    alt no token
        L-->>C: 429 + integer Retry-After; no state mutation
    else token granted
        A->>P: Mutate under pipeline lock
        opt reset
            P->>P: Clear buckets/archive/DLQ/counters/sequence/RNG
            P->>P: Increment state_generation
            P->>P: Reinitialize limiter empty at current time
            P->>P: Seed exactly 6 views + 2 clicks once
        end
        P-->>C: Result
    end
```

FastAPI validation runs before the limiter and state mutation, so an invalid burst count returns 422 without altering demo state. Reset initializes the cleared token bucket with zero tokens at the reset time; this satisfies complete state clearing without making reset an unlimited rate-limit bypass. Internal seeding bypasses the public limiter. Reads, prediction, dashboard, and all health routes never consume tokens. (Requirements 21.5–21.17)

### Benchmark and evidence flow

```mermaid
sequenceDiagram
    actor O as Authorized operator
    participant L as load_test.py
    participant A as AWS and AWS-mode API
    participant R as benchmark_report.py
    participant F as Filesystem

    O->>L: Validated arguments, optional report path
    L->>A: Read SDK region and live open shard count
    opt DLQ verification requested
        L->>A: Send valid records and one poison; verify DDB and DLQ
    end
    loop requested ramp stages
        L->>A: PutRecords calls of at most 500 records
        opt API URL supplied
            L->>A: Sequential post-stage probes
        end
    end
    L->>R: Allowlisted Run_Result after all success
    R-->>L: Canonical Markdown in memory
    L->>F: Write temporary sibling, flush, atomic replace
```

No report file is replaced before all requested checks and stages succeed. The renderer has no filesystem, environment, clock, SDK, or network access. (Requirements 4–7)

### Repository impact

| Path | Responsibility | Requirements |
| --- | --- | --- |
| `render.yaml` | One Docker Render Free service, ready health path, local/seed/public-demo literals | 19, 22 |
| `Dockerfile`, `scripts/start_api.py` | Constrained install; non-root portable one-worker startup from validated `PORT` | 19, 23.3, 23.11 |
| `api/app.py` | App-owned dependencies, redirect/health/error contracts, fixed prediction, rate-limited demo routes, reset, safe metadata | 11.8–11.9, 15, 18, 20, 21 |
| `api/local_backend.py` | Clock-owned bounded state, physical TTL eviction, deterministic capacity eviction, seed/reset, direct processor calls | 10.12, 21 |
| `api/dashboard.html` | Fixed window and score wording, ephemeral notice, reset metadata/control, escaped DLQ display | 9, 14.19, 18, 21, 22 |
| `shared/features.py` | Shared regex/validator, query boundaries, approximate active-minute aggregation, model vector | 11, 12, 15 |
| `shared/model.py` | Metadata schema validation, finite scoring, complete JSON round trip | 8, 17, 18.9–18.10 |
| `lambda_fn/lambda_function.py` | Injected processing clock, strict decode, future checks, digest/preview envelope, 129-width watermarks | 13–16 |
| `infra/pipeline_stack.py` | Bucket teardown, SNS/alarm controls, one-shard guard, table TTL | 1–3, 13.7–13.8, 15.22 |
| `scripts/train_model.py` | Invalid-line continuation, metadata-rich deterministic artifact, epoch-second output | 8, 11.7, 14.21, 18.9 |
| `scripts/benchmark_report.py`, `scripts/load_test.py` | Canonical report/extractor, combined run, atomic write, epoch-second events | 4–7, 14.21 |
| `constraints.txt`, requirement files, `pyproject.toml` | Synchronized compatible dependency windows and tool configuration | 10.1, 23.1–23.7 |
| `.github/workflows/ci.yml` | Python matrix, properties, Ruff, coverage, isolated audit, Docker build, repository/spec checks | 10.6–10.11, 23.6–23.13 |
| `tests/property/`, `tests/property_helpers.py` | Generated pure/state properties and strict DynamoDB/SQS fakes | 5.11–5.12, 10–17, 21 |
| Other `tests/` | API, local state, infrastructure, report, docs, training, dependencies, Blueprint/container examples | 1–23 |
| `README.md`, optional `notes/*.md` | Accurate terminology, limits, AWS/Render runbooks, measured-evidence rules | 6–9, 13.9–13.10, 15.14–15.15, 16.6–16.7, 18.8, 21.4, 22 |
| `.kiro/specs/pipeline-hardening/` | Tracked config, requirements, reviewed design, and task plan | 9.17 |

## Components and Interfaces

### 1. Shared clock, event, user-ID, and window contracts

```python
class ProcessClock(Protocol):
    def time(self) -> float: ...

USER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_\-:.]+$")
MAX_USER_ID_LENGTH = 128
MAX_TIMESTAMP = 253_402_300_799
ALLOWED_FUTURE_SKEW_SECONDS = 300
FIXED_LOOKBACK_MINUTES = 5


def validate_user_id(value: object) -> str: ...
def validate_event(value: object) -> ValidEvent: ...
def get_query_boundary(query_time: int) -> tuple[int, int]: ...
```

`SystemClock` is the runtime default; tests pass a mutable fake clock. `validate_user_id` requires a string of length 1–128 and a full regex match; whitespace-only values, Unicode outside the pattern, slash-like path content, and overlength values fail with `ValueError`. FastAPI uses the exported pattern text and length, then calls the same helper defensively, so ingestion and querying cannot drift. `validate_event` checks container and field types before membership or numeric operations, excludes booleans, bounds timestamps to `[1, MAX_TIMESTAMP]`, drops extra keys, and normalizes every rejection that can arise from a JSON value to `ValueError`. (Requirement 11)

`get_query_boundary` returns exactly `((query_time - 300) // 60, query_time // 60)`. Feature aggregation considers a bucket active only when its integer `window_min` is within that inclusive range. It does not use `last_event_ts >= query_time - 300`, because that would remove the specified minute-bucket approximation. (Requirements 15.1, 15.5–15.13)

### 2. Model artifact, training, and scoring

The artifact remains plain JSON and gains required metadata under one `metadata` object. `LogisticModel.from_dict` validates metadata before constructing a model; `to_dict` reproduces it. No sklearn, numpy, pickle, or executable serializer enters serving. (Requirements 8, 17, 18.9)

```python
@dataclass(frozen=True)
class ArtifactMetadata:
    schema_version: int
    feature_lookback_minutes: int
    label_horizon_seconds: int
    synthetic_data: bool
    training_seed: int
    training_config: Mapping[str, object]
    model_version: str
    test_metrics: Mapping[str, int | float]

@dataclass(frozen=True)
class LogisticModel:
    feature_names: tuple[str, ...]
    coefficients: tuple[float, ...]
    intercept: float
    means: tuple[float, ...]
    scales: tuple[float, ...]
    metadata: ArtifactMetadata
```

Required metadata values are schema version 1, lookback 5, horizon 600, `synthetic_data=true`, seed 7, the complete default configuration, a non-empty content-derived version, and finite test metrics with train count, test count, and AUC. The training script serializes a canonical pre-version object, derives `model_version` from its SHA-256 digest, and writes the final JSON. This removes the current wall-clock version nondeterminism. (Requirement 8.2–8.3)

The existing bundled artifact predates metadata and is not migrated by hand. Implementation runs the default training command once, replaces the whole file with that output, and updates README model figures from the same stdout. A consistency test reruns training to a temporary path, ignores only `metadata.model_version`, uses the required coefficient/intercept and mean/scale tolerances, validates exact sample counts and AUC tolerance, and completes under 60 seconds. The requirements' verified baseline figures are evidence to check, not values copied into an artifact by the implementation. (Requirement 8)

`predict_proba` converts inputs to float with conversion errors normalized to `ValueError`, requires exactly `len(MODEL_FEATURES)` finite values, and rejects a NaN linear score. Finite-input arithmetic overflow may produce positive or negative infinity and the stable sigmoid saturates to 1.0 or 0.0. The API validates metadata against serving constants during lifespan before accepting traffic and logs only a sanitized configuration failure if it disagrees. (Requirements 17, 18.9–18.10)

### 3. Stream processor and event-time policy

```python
def process_batch(
    event: Mapping[str, object],
    *,
    table: DynamoTable,
    sqs: SqsClient,
    dlq_url: str,
    clock: ProcessClock,
) -> dict[str, list[dict[str, str]]]: ...
```

The function captures `batch_time = clock.time()` once per batch, derives `processing_time = int(batch_time)` and `received_at_epoch_ms = int(batch_time * 1000)`, and uses the same millisecond value for bucket update metadata. Each record passes strict base64 decoding, UTF-8 decoding, JSON parsing, millisecond-unit classification, and `validate_event`. A valid absolute timestamp above `processing_time + 300` becomes poison. A positive integer whose scale is consistent with `processing_time * 1000` receives the stable sanitized reason `timestamp_must_use_epoch_seconds`; other future timestamps use `timestamp_too_far_in_future`. Parser recursion and timestamps above `MAX_TIMESTAMP` also remain per-record poison. (Requirements 14.1–14.3, 14.9–14.10)

The function accepts arbitrarily old valid events and writes their event-time minute. Out-of-order writes increment counters while retaining the maximum event timestamp. Producers in the demo, training script, and load test always use positive integer epoch seconds. (Requirements 14.21, 15.16–15.21)

### 4. DLQ envelope and privacy boundary

```python
MAX_PREVIEW_CODEPOINTS = 4_096
MAX_PREVIEW_UTF8_BYTES = 16_384
MAX_DLQ_BODY_BYTES = 262_144


def build_dlq_envelope(record: Mapping[str, object], diagnostic: Diagnostic) -> str: ...
```

Strictly decoded bytes are always the digest input when base64 succeeds, even if UTF-8 or later parsing fails. If base64 fails, the exact received base64 text encoded as UTF-8 is the digest input. The preview source is decoded text when available or `<base64:...>` otherwise. A prefix helper chooses the longest prefix satisfying both preview limits; `payload_truncated` is true exactly when a suffix was omitted. SHA-256 covers the complete digest input, never the preview. (Requirements 14.7–14.14)

The compact envelope fields are `reason`, `payload_preview`, `payload_digest`, `payload_truncated`, `sequence_number`, `partition_key`, optional `source_arn`, and `received_at_epoch_ms`. Reasons come from a small allowlist and contain no raw parser or SDK message. Serialization uses `ensure_ascii=True`, compact separators, and `allow_nan=False`; a final UTF-8 length/repertoire assertion runs before send. With at most 4,096 code points and 16 KiB of source UTF-8, even worst-case ASCII escaping leaves ample room below 262,144 bytes. There is no `raw_payload` field. (Requirements 14.11–14.16, 14.20)

Successful poison delivery counts as processed. A send failure reports that record. At-least-once redelivery sends another envelope with the same sequence number and digest. The dashboard inserts reason and preview through `textContent` or the existing complete `escapeHtml` function; tests use hostile full values to ensure no unescaped fragment reaches `innerHTML`. (Requirements 14.17–14.20)

### 5. Aggregation, replay watermark, and single-shard guard

The bucket aggregator retains its ordered oracle: counters conserve records, each sequence appears once in input order, maximum event time wins, and the last input event wins an equal-timestamp tie. (Requirement 12)

```python
SEQ_WIDTH = 129
_SEQUENCE_PATTERN = re.compile(r"^[0-9]{1,129}$")


def pad_seq(value: str) -> str:
    # validate full ASCII decimal form, then zfill(129)
    ...
```

Empty, non-ASCII-decimal, signed, whitespace-padded, and over-width strings raise `ValueError`. Fixed-width lexical order then equals integer order for all documented values. The conditional fast/slow watermark algorithm remains because generated Kinesis redelivery tests already match it well. Failure identifiers are deduplicated with a set and emitted in current-batch order. (Requirements 13.1–13.6, 16.1–16.5)

`RealtimePipelineStack` checks `shard_count == 1` before creating the Kinesis construct and raises a message naming the single-shard idempotency constraint otherwise. It always synthesizes one provisioned shard. README removes scale-up advice and requires deleting/recreating the destructive demo table before deploying 129-width watermarks. Future resharding requires shard-aware watermarks or producer event IDs and is out of scope. (Requirements 13.7–13.10, 16.6–16.7)

### 6. Prediction query and response

```python
def query_buckets(table, user_id: str, query_time: int) -> list[Mapping[str, object]]:
    lower, upper = get_query_boundary(query_time)
    return table.query(
        KeyConditionExpression=(
            Key("user_id").eq(user_id) & Key("window_min").between(lower, upper)
        ),
        Limit=6,
    ).get("Items", [])
```

DynamoDB primary keys prevent duplicate minute keys, so the inclusive range contains at most six items and needs no pagination. An unexpected `LastEvaluatedKey` is logged as an invariant failure and converted to the same safe feature-store-unavailable response rather than silently widening the query. The local table evaluates the same lower and upper bounds. (Requirements 15.1–15.4)

The endpoint declares an integer query parameter defaulting to 5, then checks equality to 5 before capturing query time or calling the backend. FastAPI rejects non-integers; the endpoint rejects every other integer with 422. It returns `conversion_score`, never `purchase_probability`, plus fixed Window Metadata. (Requirement 18.1–18.7)

Feature merge sums every bucket in the active minute range, reports the active count, computes CTR with `max(views, 1)`, divides event count by 5, and chooses last-event fields independently of input order. Recency is non-negative and below 360 seconds for active minute buckets; model-vector recency is clamped to `[0, 300]`. Empty output has zero counters and null recency, last timestamp, and freshness. (Requirements 15.5–15.13)

### 7. FastAPI application state, health, and safe errors

Lifespan builds one `AppServices` object and stores it on `app.state`:

```python
@dataclass
class AppServices:
    mode: Literal["local", "aws"]
    model: LogisticModel
    table: object
    pipeline: LocalKinesisPipeline | None
    kinesis: object | None
    clock: ProcessClock
    public_demo: bool
```

Routes resolve dependencies from this object. No route swaps Lambda globals. Tests construct isolated applications or replace one `AppServices` value, preventing concurrent local pipelines from sharing mutable backend state. (Requirements 20, 21)

- `GET /` returns `RedirectResponse("/dashboard", status_code=307)`.
- `GET /health/live` returns `{"status": "live"}` and touches no model or backend.
- `GET /health/ready` validates model compatibility and then calls either `pipeline.check_ready()` or the AWS readiness query.
- `GET /health` invokes exactly the readiness implementation and returns the same body/status.

The local readiness method only verifies initialized state, validated capacities, and lock accessibility; it does not seed, purge, increment a counter, or otherwise mutate. The AWS probe issues one eventually consistent query against the fixed valid partition key `healthcheck`, `Limit=1`, no pagination, and a minimal projection. Its client uses two-second connection/read timeouts and `total_max_attempts=1`. It never scans or writes. (Requirement 20.2–20.5)

Public failures have only a stable code and message:

```json
{"error":{"code":"service_not_ready","message":"Service is not ready."}}
```

```json
{"error":{"code":"feature_store_unavailable","message":"Feature store is temporarily unavailable."}}
```

Readiness catches backend failures and returns the first shape with 503. Prediction catches AWS query failures and invariant failures and returns the second. `logger.exception` records operation, mode, exception type, and request correlation context server-side; raw SDK text, resource names, URLs, ARNs, credentials, and traces never enter response JSON. (Requirements 20.6–20.10)

### 8. Bounded local backend, seed, reset, and rate limiter

`LocalKinesisPipeline` receives all configuration and a clock at construction. Positive-integer parsing occurs before the app finishes startup. The environment interfaces are `LOCAL_BUCKET_LIMIT` (default 5,000), `LOCAL_ARCHIVE_LIMIT` (1,000), `LOCAL_DLQ_LIMIT` (200), `DEMO_RATE_LIMIT_REQUESTS` (60), and `DEMO_RATE_LIMIT_WINDOW_SECONDS` (60); `DEMO_BURST_LIMIT` remains the fixed requirement value 500. Invalid values raise a sanitized configuration error that names only the setting. (Requirements 21.9–21.17)

All state-changing methods use one re-entrant pipeline lock. The table calls `_purge_expired(now)` at the start of get, update, query, count, and snapshot operations; expired items are physically deleted. Before inserting a new unexpired bucket at capacity, it evicts `min((expires_at, user_id, window_min))`. Archive and DLQ entries carry monotonic insertion sequence and evict the oldest sequence first. Caps apply after every operation. (Requirements 21.9–21.11)

The pipeline owns `random.Random(DEMO_SEED)`. `seed_once()` captures one integer clock time and writes exactly six views and two clicks for `demo-user-1`, with no purchase. A locked `seed_applied` flag makes repeated startup calls no-ops. Reset clears buckets, archive, DLQ, counters, sequence state, RNG state, and limiter state; increments `state_generation`; records the new seed time; initializes the limiter empty at that time; and invokes the internal seed exactly once. (Requirements 21.2–21.6)

The token bucket has capacity `request_count`, refill rate `request_count / window_seconds`, and one shared balance for event, burst, poison, replay, and reset routes. A denied request computes `Retry-After = max(1, ceil(seconds_to_one_token))` before any pipeline mutation. FastAPI parameter validation precedes token consumption. Root, dashboard, health, prediction, and stats bypass the limiter. (Requirements 21.12–21.16)

`/demo/stats` exposes only safe explanatory metadata: `ephemeral=true`, `public_demo`, `process_started_at_epoch`, `state_generation`, `state_seeded_at_epoch`, configured caps, and aggregate counters. The dashboard uses these values to show that a generation changed after reset or restart. It also displays a persistent Render Free sleep/restart notice. (Requirements 21.1, 21.4, 22.6–22.7)

### 9. Infrastructure hardening

The model bucket adds auto-delete while retaining versioning, SSE-S3, public blocking, SSL enforcement, and destructive demo removal. Template tests identify the custom resource/provider role and verify bucket/object-only permissions. (Requirement 1)

A pure alarm-email validator implements only the required boundary and names `alarm_email` on failure. The stack reads that CDK context key only, creates one unencrypted standard SNS topic with SSL enforcement, grants `cloudwatch.amazonaws.com` exact-topic publish with `aws:SourceAccount`, adds zero or one email subscription, attaches all three alarm actions, and emits `AlarmTopicArn`. If encryption is added later, synthesis must use a customer-managed key with the required CloudWatch decrypt/data-key policy. (Requirement 2)

The test policy iterator yields statements from IAM policies, managed policies, role inline policies, and S3/SQS/SNS resource policies. It rejects scalar/list wildcard resources everywhere and wildcard principals on resource-policy Allows, while permitting a wildcard principal on TLS Deny. Diagnostics include logical ID and statement. It runs on with-email and without-email templates and verifies an IAM policy exists. (Requirement 3)

DynamoDB continues to configure TTL on `expires_at`; stream writes use `window_min * 60 + 3,600`. The application bounds provide query correctness regardless of delayed TTL deletion. (Requirements 9.14, 15.21–15.22)

### 10. Benchmark report, load test, and documentation integrity

`scripts/benchmark_report.py` exposes pure `render_report`, `extract_run_result`, and finite-millisecond extraction helpers. It rebuilds fixed allowlisted dictionaries, preserves stage order and recorded finite digits, writes `n/a` for absent/non-finite cells, converts non-finite embedded JSON to null, escapes metadata table structure, defines every measurement, and rejects an empty result. Equal results render identical LF-terminated text. (Requirement 5)

The load-test CLI validates rates and duration before any send-capable client use; retains ramp-only and DLQ-only console shapes; adds explicit combined mode, `--environment-note`, and `--report`; performs DLQ verification before ramps; records only allowed metadata; and atomically replaces a report through a flushed temporary sibling after complete success. (Requirement 4)

Docs consistency tests scan README and optional notes. With no `RESULTS.md`, every numeric latency claim fails. With a report, extraction/re-rendering must be canonical and each same-line-linked claim must equal a finite report measurement as a decimal. The report can only come from the manual AWS run. (Requirements 6–7)

Public documentation tests also reject forbidden product wording, probability wording, active Vercel targeting, account-specific Render URLs before acceptance, complete-raw-payload descriptions, and unsupported scale-up claims. They require the correct product/store terms and every stated limitation. Optional notes receive equivalent corrections when present. (Requirements 9, 13.9–13.10, 15.14–15.15, 16.6–16.7, 18.8, 22.8–22.10)

### 11. Render and AWS manual runbooks

The Render runbook instructs the operator to connect GitHub, create the Blueprint service, confirm Free plan and no secret prompt, deploy, wait through cold start, and test redirect, dashboard, liveness, readiness, fixed prediction, reset/reseed, rate limiting, and prediction availability while mutations are blocked. Only after these pass may the operator copy the generated URL to GitHub Homepage and Devpost. The URL is labeled an ephemeral Local Mode demo, not AWS. Render account actions and metadata edits are explicitly manual. (Requirement 22)

The AWS runbook preserves the ordered deploy/confirm/output/upload, same-region API, alarm notification, combined DLQ/ramp report, review/linked-claim commit, stop/destroy/absence check, and log cleanup workflow. Prerequisites and billable resources remain explicit. (Requirement 7)

### 12. Dependency constraints and CI gates

The repository adds one `constraints.txt`. It uses only package names and compatible ranges, no hashes, URLs, environment-specific wheels, or platform markers. The initial compatibility windows are:

| Package or family | Range | Role |
| --- | --- | --- |
| `boto3` | `>=1.34,<2` | AWS runtime/tests |
| `fastapi` | `>=0.115,<1` | API runtime |
| `starlette` | `>=1.3.1,<2` | Transitive TestClient compatibility and security floor |
| `uvicorn` | `>=0.29,<1` | Container runtime |
| `pytest` | `>=9.0.3,<10` | Tests |
| `httpx` | `>=0.27,<1` | TestClient transport |
| `httpx2` | `>=2.17,<3` | Preferred TestClient transport for Starlette 1.x |
| `hypothesis` | `>=6.100,<7` | Property tests |
| `numpy` | `>=1.26,<3` | Training |
| `scikit-learn` | `>=1.4,<2` | Training |
| `aws-cdk-lib` | `>=2.140,<3` | Infrastructure |
| `constructs` | `>=10,<11` | Infrastructure |
| `PyYAML` | `>=6,<7` | Blueprint structure tests |
| `ruff` | `>=0.8,<1` | Lint |
| `coverage` | `>=7.6,<8` | Line coverage |
| `pip-audit` | `>=2.7,<3` | Vulnerability audit |

Runtime direct ranges are identical in `requirements.txt` and `pyproject.toml`; dev direct ranges are identical in `requirements-dev.txt` and the `dev` extra after normalized package-name/extras comparison. `starlette` is a constraint, not an independently installed direct dependency. README, Docker, and CI all install with `python -m pip install -c constraints.txt -r ...`, followed by `python -m pip check`. The Python 3.11 and 3.12 jobs prove the common range resolves on both platforms. (Requirements 23.1–23.4)

The Starlette floor is above the TestClient `app=` deprecation fix and every Starlette advisory published through 1.3.1. Starlette 1.x warns when `TestClient` falls back to `httpx`, so the dev dependencies include `httpx2`. Pytest turns that specific TestClient deprecation into an error, and an API test records warnings while constructing/using `TestClient` to prevent regression. The audit job upgrades the runner's `pip` and `setuptools` before auditing, because the runner image ships older releases with published advisories. (Requirement 23.5)

CI uses these fail-fast jobs:

1. A Python 3.11/3.12 matrix installs constrained development dependencies, sets `CI=true`, and blocks runtime network access in functional tests. A small Python timeout wrapper runs `coverage run --parallel-mode -m pytest -m property` with a 60-second limit; a second command runs `coverage run --parallel-mode -m pytest -m "not property"`. Coverage data is then combined, so every offline test runs once and every property execution remains under the timeout.
2. Coverage measures line coverage with `source = api, infra, lambda_fn, scripts, shared` and `coverage report --fail-under=80`. Tests are not counted as first-party source.
3. Ruff runs `ruff check api infra lambda_fn scripts shared tests` with a Python 3.11 target; no auto-fix occurs in CI.
4. A separate audit job installs the constrained environment and runs `python -m pip_audit --strict`. It is the only test-quality job allowed to contact an advisory service; default failure output includes package and advisory ID.
5. One non-matrix Docker job runs `docker build` only. It does not start the image or a watcher.
6. Repository checks parse dependency declarations, Blueprint/container structure, documentation, spec tracking, and the exact README collection count.

No gate uses `continue-on-error`. A failure in either interpreter, Ruff, coverage, audit, Docker build, or repository/spec checks fails the workflow. (Requirements 10, 23.6–23.13)

## Data Models

### Valid event and query boundary

```python
ValidEvent = TypedDict(
    "ValidEvent",
    {"user_id": str, "event_type": Literal["view", "click", "purchase"], "timestamp": int},
)

QueryBoundary = tuple[int, int]  # inclusive lower and upper window_min
```

A valid timestamp is an epoch second in `[1, 253402300799]`. A query boundary is always based on one captured integer query time and fixed 300 seconds. (Requirements 11, 15.1)

### Bucket aggregate

```text
(user_id: str, window_min: int) -> {
  total_events, view_count, click_count, purchase_count: non-negative int,
  last_event_type: "view" | "click" | "purchase",
  last_event_ts: int,
  updated_at_ms: int,
  expires_at: window_min * 60 + 3600,
  max_seq: exactly 129 ASCII digits
}
```

A local bucket additionally has deterministic capacity ordering by `(expires_at, user_id, window_min)`. (Requirements 12, 13, 15.21, 16, 21.9–21.11)

### Model artifact

```json
{
  "feature_names": ["<exact MODEL_FEATURES order>"],
  "coefficients": [0.0],
  "intercept": 0.0,
  "means": [0.0],
  "scales": [1.0],
  "metadata": {
    "schema_version": 1,
    "feature_lookback_minutes": 5,
    "label_horizon_seconds": 600,
    "synthetic_data": true,
    "training_seed": 7,
    "training_config": {
      "users": 3000,
      "duration_seconds": 7200,
      "lookback_minutes": 5,
      "label_horizon_seconds": 600,
      "sample_every_seconds": 120,
      "train_fraction": 0.8,
      "class_weight": "balanced",
      "calibrated": false
    },
    "model_version": "sha256:<content digest>",
    "test_metrics": {
      "train_samples": 0,
      "test_samples": 0,
      "test_auc": 0.0
    }
  }
}
```

Array lengths equal `len(MODEL_FEATURES)` and all model numbers/metrics are finite; scales normalize zero training variance to 1. The zeros above describe types only and are not a replacement artifact or claimed result. (Requirements 8, 17, 18.9)

### Prediction response and window metadata

```json
{
  "user_id": "demo-user-1",
  "conversion_score": 0.0,
  "model_version": "sha256:<content digest>",
  "features": {},
  "window": {
    "lookback_minutes": 5,
    "description": "minute-bucketed approximate 5-minute window",
    "maximum_oldest_minute_overcount_seconds": 59
  },
  "inference_latency_ms": 0.0,
  "feature_freshness_ms": null
}
```

The example values define shape only. Public prose describes the score as relative first-purchase propensity over the next ten minutes on synthetic data. (Requirements 9.15–9.16, 15.14, 18.5–18.8)

### DLQ envelope

```json
{
  "reason": "invalid_json",
  "payload_preview": "bounded diagnostic prefix",
  "payload_digest": "64 lowercase hexadecimal SHA-256 characters",
  "payload_truncated": true,
  "sequence_number": "123",
  "partition_key": "demo-user-1",
  "source_arn": "optional source ARN",
  "received_at_epoch_ms": 0
}
```

The compact serialized body is ASCII-safe and at most 262,144 UTF-8 bytes. It contains no `raw_payload`. (Requirements 14.11–14.20)

### Health and public error responses

```python
ReadyResponse = TypedDict(
    "ReadyResponse",
    {
        "status": Literal["ready"],
        "mode": Literal["local", "aws"],
        "model_version": str,
        "public_demo": bool,
    },
)

PublicError = TypedDict(
    "PublicError",
    {"error": {"code": str, "message": str}},
)
```

`/health` and `/health/ready` return the same `ReadyResponse` or the same `PublicError` and status. `/health/live` has the separate minimal live shape. (Requirement 20)

### Local demo state and token bucket

```python
LocalDemoMetadata = TypedDict(
    "LocalDemoMetadata",
    {
        "ephemeral": Literal[True],
        "public_demo": bool,
        "process_started_at_epoch": int,
        "state_generation": int,
        "state_seeded_at_epoch": int | None,
    },
)

TokenBucket = {
    "capacity": int,
    "tokens": float,
    "refill_per_second": float,
    "last_refill_time": float,
}
```

The pipeline also owns bounded bucket, archive, and DLQ collections; counters; a monotonic sequence; a deterministic RNG; and the seed-applied flag. Nothing is persisted outside process memory. (Requirement 21)

### Render Blueprint

```yaml
services:
  - type: web
    runtime: docker
    plan: free
    dockerfilePath: ./Dockerfile
    healthCheckPath: /health/ready
    envVars:
      - key: LOCAL_MODE
        value: "true"
      - key: LOCAL_SEED_DEMO
        value: "true"
      - key: PUBLIC_DEMO
        value: "true"
      - key: DEMO_SEED
        value: "7"
```

The actual Blueprint also has a non-account-specific service name and no other resources or sensitive values. (Requirement 19)

### Benchmark result

```python
RunMetadata = TypedDict(
    "RunMetadata",
    {
        "run_start_utc": str,
        "aws_region": str,
        "open_shard_count": int,
        "target_rates": list[int],
        "stage_duration_seconds": int,
        "simulated_user_count": int,
        "worker_thread_count": int,
        "api_probe_sample_count": int | None,
        "environment_note": str | None,
    },
)

StageResult = TypedDict(
    "StageResult",
    {
        "target_eps": int,
        "sent": int,
        "accepted": int,
        "failed": int,
        "throttled": int,
        "achieved_eps": int | float | None,
        "put_records_p50_ms": int | float | None,
        "put_records_p99_ms": int | float | None,
        "client_mean_ms": int | float | None,
        "client_p99_ms": int | float | None,
        "server_mean_ms": int | float | None,
        "server_p99_ms": int | float | None,
        "feature_freshness_mean_ms": int | float | None,
    },
)

DLQCheckResult = TypedDict(
    "DLQCheckResult",
    {
        "valid_events_sent": int,
        "events_counted": int,
        "poison_pill_found": bool,
        "passed": bool,
    },
)

RunResult = TypedDict(
    "RunResult",
    {
        "metadata": RunMetadata,
        "stages": list[StageResult],
        "dlq_check": DLQCheckResult | None,
    },
)
```

Every result dictionary is rebuilt from these exact allowlists. Resource identifiers, endpoint URLs, credentials, account IDs, and per-user diagnostics are excluded. (Requirements 4–6)

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system-essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Redundancy Reflection

The acceptance-criteria prework classified pure transformations and bounded in-memory state machines as property-test candidates. Fixed CDK shapes, route examples, UI wording, documentation, CI topology, external advisory behavior, and manual AWS/Render operations remain example, smoke, or integration tests. The candidate properties were reduced before writing:

- Report determinism, metadata completeness, stage ordering, finite digit preservation, embedded JSON, and finite/null extraction are one canonical round-trip property. Non-finite normalization and hostile notes remain separate because they exercise different domains.
- Event rejection type, normalized keys, accepted domain, and idempotence are one validator property. API user-ID parity and JSONL continuation remain separate because they cross different interfaces.
- Counter conservation, placement, maxima, and equal-time tie behavior share one ordered aggregation oracle. Permutation invariance remains a separate metamorphic property.
- Replay counters, timestamps, and last-event types share one convergence property. Immediate duplicate idempotence and failure identifier selection remain separate.
- Future-time classification is separate from mixed-batch isolation. DLQ preview, truncation, digest, schema, size, allowed characters, and absence of raw payload are one envelope property because they all describe one serialized value. Redelivery remains a state-trace property.
- Query-boundary arithmetic, selected minute keys, future exclusion, and the 59-second overcount share one boundary property. Feature arithmetic/order/vector safety and ingestion-time late/future behavior remain separate.
- Model scoring and artifact round trips remain separate because numerical behavior does not imply serialization fidelity.
- Local seeding/reset, bounded collection eviction, and token-bucket behavior remain three properties because each has an independent state oracle.
- Strict fake parity remains explicit because generated tests are only meaningful if the fakes reject the same numeric/message domains they claim to model.

Each property below maps to exactly one Hypothesis test. No property calls AWS, Render, an advisory service, a real clock, or `sleep`.

### Property 1: Canonical benchmark report round trip

*For any* valid `RunResult` containing finite measurements or null and at least one stage or DLQ result, rendering and extracting shall return an equal result; equal mappings with different insertion order shall render identical text; and all metadata fields, stage fields, stage order, and finite digit representations shall be preserved.

**Validates: Requirements 5.2, 5.3, 5.4, 5.6, 5.10, 5.11**

### Property 2: Non-finite report measurements are unavailable

*For any* stage measurement field that is absent, null, NaN, positive infinity, or negative infinity, the visible cell shall be `n/a` and the embedded JSON value shall be null, while unrelated finite fields remain unchanged.

**Validates: Requirements 5.5, 5.10**

### Property 3: Environment notes cannot alter report structure

*For any* environment-note string, including arbitrary Unicode, pipes, backticks, heading characters, carriage returns, and line feeds, rendering shall preserve fixed heading, row, and fence structure, and extraction shall recover the exact original note.

**Validates: Requirements 5.12**

### Property 4: Alarm-email validation matches the declared predicates

*For any* supplied string, validation shall raise `ValueError` containing `alarm_email` exactly when the value contains whitespace, has other than one `@`, has an empty local part, or has no dot after `@`; otherwise it shall return the string unchanged.

**Validates: Requirements 2.5**

### Property 5: Event validation is total, exact, and idempotent

*For any* JSON-representable value, `validate_event` shall either raise `ValueError` or return exactly `user_id`, `event_type`, and `timestamp`; a returned value shall satisfy the shared user pattern, valid event-type set, and integer timestamp bounds, preserve input-equivalent values, and remain equal after validation again.

**Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5, 11.6**

### Property 6: API and ingestion share the user-ID domain

*For any* string, the shared user-ID helper and Prediction API shall agree on validity under `USER_ID_PATTERN` and the 128-character maximum; every invalid value that can be represented in a request shall produce HTTP 422 before a backend query.

**Validates: Requirements 11.4, 11.8, 11.9**

### Property 7: Invalid training lines do not stop later lines

*For any* finite sequence of blank lines, valid event JSON lines, malformed JSON, parser-over-nested JSON, and schema-invalid JSON, the training loader shall return exactly the normalized valid events in source order.

**Validates: Requirements 11.7**

### Property 8: Bucket aggregation matches an independent ordered oracle

*For any* finite list of unique sequence numbers paired with valid events, aggregation shall match an independent oracle for bucket keys, all counters, input-ordered sequence lists, maximum timestamp, and the type of the last input tied at that maximum.

**Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.6, 12.7**

### Property 9: Bucket aggregation preserves order-independent fields

*For any* valid record list and any permutation, both aggregations shall have equal bucket keys, counters, maximum timestamps, and sequence-number sets; a bucket with a unique maximum shall also have the same last-event type.

**Validates: Requirements 12.5, 12.6**

### Property 10: Finite one-shard redelivery converges to distinct-event state

*For any* ordered single-shard valid-event stream, partition into batches of 1 through 100, and finite transient DynamoDB failure schedule, redelivery from the lowest reported sequence shall eventually leave counters, maximum timestamps, and last-event types equal to aggregating each distinct event once in sequence-number order.

**Validates: Requirements 13.1, 13.2, 13.3**

### Property 11: Immediate successful duplicate delivery is a no-op

*For any* successful valid batch, delivering the identical batch again shall leave the complete DynamoDB fake snapshot unchanged.

**Validates: Requirements 13.4**

### Property 12: Bucket failures select exact ordered identifiers

*For any* current batch and generated failed-bucket subset, `batchItemFailures` shall contain all and only current-batch sequence numbers in failed buckets, each at most once and in batch order.

**Validates: Requirements 13.5, 13.6**

### Property 13: Stream ingress enforces the processing-time boundary

*For any* processing time and otherwise valid event timestamp, a timestamp at or below `processing_time + 300` shall pass ingress time validation, a timestamp above it shall be poison, and a millisecond timestamp derived from the processing time shall be poison with the sanitized epoch-seconds reason; all behavior shall follow the injected clock.

**Validates: Requirements 14.1, 14.2, 14.3, 14.10**

### Property 14: Mixed poison batches isolate malformed records

*For any* batch containing valid events and poison records, when all writes and sends succeed the handler shall return no failures, count every valid event exactly once, and send exactly one envelope for each poison record; when selected DLQ sends fail, it shall report exactly those poison sequence numbers in batch order.

**Validates: Requirements 14.4, 14.5, 14.6, 14.17**

### Property 15: DLQ envelopes preserve bounded diagnostics without raw payloads

*For any* diagnostic input and sanitized reason, the envelope preview shall equal the complete diagnostic representation or a prefix, contain at most 4,096 code points and 16,384 UTF-8 source bytes, set truncation exactly when a suffix is omitted, carry the SHA-256 digest of the complete digest input, contain all required metadata and no `raw_payload`, serialize only allowed SQS characters, and remain at most 262,144 UTF-8 bytes.

**Validates: Requirements 14.7, 14.8, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.20**

### Property 16: Poison redelivery retains diagnostic identity

*For any* poison record and positive redelivery count, each successful delivery shall add one envelope with the same sequence number and payload digest; a failed delivery shall add no envelope and shall report the sequence once.

**Validates: Requirements 14.18**

### Property 17: Fixed query boundaries select only the six active minute keys

*For any* query time and bucket collection, the boundary shall equal `((query_time - 300) // 60, query_time // 60)`; the selected keys shall all lie inclusively in that range, number at most six, exclude future minutes, and include no event more than 59 seconds older than the exact cutoff.

**Validates: Requirements 15.1, 15.2, 15.3, 15.4, 15.12, 15.13**

### Property 18: Fixed-window features match the active-minute oracle

*For any* query time and finite bucket collection, feature counters, active count, CTR, events per minute, recency, freshness, last-event fields, and empty-state fields shall equal an independent inclusive-minute oracle; permutations of distinct-minute active buckets shall not change the specified outputs, and `to_model_input` shall return exactly `len(MODEL_FEATURES)` finite floats with recency in `[0, 300]`.

**Validates: Requirements 15.5, 15.6, 15.7, 15.8, 15.9, 15.10, 15.11**

### Property 19: Event-time writes and visibility follow minute boundaries

*For any* accepted late, out-of-order, or allowed-future event, ingestion shall increment its event-time bucket and preserve the maximum timestamp; a bucket below the lower boundary shall be hidden, an allowed future-minute bucket shall remain hidden until its minute is current, and every write shall set expiry to `window_min * 60 + 3,600`.

**Validates: Requirements 15.16, 15.17, 15.18, 15.19, 15.21**

### Property 20: Full-width sequence padding preserves numeric order

*For any* two ASCII decimal sequence numbers of 1 through 129 digits, each padded result shall contain exactly 129 digits with the same integer value and padded lexical comparison shall equal numeric comparison; every empty, non-decimal, or over-width input shall raise `ValueError`.

**Validates: Requirements 16.1, 16.2, 16.3, 16.4, 16.5**

### Property 21: Model scoring is bounded or rejects invalid numerics

*For any* accepted finite model and vector of `len(MODEL_FEATURES)` finite values, a non-NaN linear score shall produce a conversion score in `[0, 1]`, including exact saturation for infinities caused by finite arithmetic overflow; a NaN linear score or any non-finite input shall raise `ValueError`.

**Validates: Requirements 17.1, 17.2, 17.3, 17.6**

### Property 22: Accepted model artifacts round trip with metadata

*For any* artifact accepted by `from_dict`, converting with `to_dict`, serializing with `json.dumps`, and loading with `from_json` shall produce an equal model including all metadata; any generated removal, malformed value, non-finite number, or serving-constant mismatch in required fields shall be rejected.

**Validates: Requirements 17.4, 17.5, 18.9**

### Property 23: Unsupported lookbacks never query state

*For any* integer lookback other than 5, the Prediction API shall return HTTP 422 and leave the DynamoDB or Local Backend query spy untouched.

**Validates: Requirements 18.3**

### Property 24: Container port parsing is portable and single-worker

*For any* decimal port in `[1, 65535]`, the Python launcher shall call Uvicorn with that port, host `0.0.0.0`, and one worker; invalid supplied values shall fail before Uvicorn starts.

**Validates: Requirements 19.7**

### Property 25: Demo seeding and reset establish exactly one seed state

*For any* local state produced by valid mutation sequences and any injected reset time, repeated startup seeding shall be idempotent, while reset shall clear prior state, increment the generation, and establish exactly six views and two clicks for `demo-user-1` at the reset time with no purchase.

**Validates: Requirements 21.2, 21.3, 21.6**

### Property 26: Local collections remain bounded with deterministic eviction

*For any* generated sequence of bucket, archive, and DLQ operations and injected clock advances, observed expired buckets shall be physically removed, collection sizes shall never exceed their positive caps, bucket overflow shall evict the minimum `(expires_at, user_id, window_min)`, and archive/DLQ overflow shall evict oldest insertion sequence first.

**Validates: Requirements 21.9, 21.10, 21.11**

### Property 27: The shared token bucket blocks before mutation

*For any* sequence of demo mutation routes, validated burst counts, and monotonic injected times, acceptance shall match an independent token-bucket model; every denial shall return 429 with the integer ceiling to the next token and leave local state unchanged, and all mutation routes shall consume from the same budget.

**Validates: Requirements 21.13, 21.14**

### Property 28: Invalid demo bounds fail without state mutation

*For any* burst count outside 1 through 500, the API shall return 422 with an unchanged snapshot; and for any non-positive or non-integer local capacity, limiter request count, or limiter window, startup shall fail with a sanitized configuration error.

**Validates: Requirements 21.12, 21.17**

### Property 29: The strict DynamoDB fake matches SDK numeric acceptance

*For any* generated numeric key or expression value, the strict fake shall accept it exactly when boto3's DynamoDB `TypeSerializer` accepts it and shall reject it before mutation otherwise.

**Validates: Requirements 10.4**

### Property 30: The strict SQS fake enforces the declared message boundary

*For any* generated message body, the strict fake shall accept it exactly when its UTF-8 encoding is at most 262,144 bytes and every character belongs to `SQS_Allowed_Characters`; rejected bodies shall not be captured.

**Validates: Requirements 10.5**

## Error Handling

| Boundary | Detection | Behavior | Public exposure | Verification | Requirements |
| --- | --- | --- | --- | --- | --- |
| Invalid `alarm_email` | Pure context validator | Fail synthesis with `ValueError` naming the key | No partial deployment | Property 4 and invalid synthesis cases | 2.5, 2.9, 2.12 |
| Unsupported shard count | CDK constructor guard | Fail construction/synthesis before stream creation | Single-shard explanation | Parameterized infra examples | 13.7–13.8 |
| Model bucket auto-delete failure | CloudFormation custom resource | Keep deletion failed and visible; operator corrects and retries | No false success claim | Template tests and manual destroy | 1 |
| Invalid artifact or metadata | `from_dict` and lifespan compatibility check | Raise `ValueError`; abort startup before serving | Sanitized configuration log; no response endpoint | Properties 22 and startup examples | 8, 17.4–17.5, 18.9–18.10 |
| Invalid `PORT` | Python launcher decimal/range parser | Exit non-zero before Uvicorn | Short sanitized stderr message | Property 24 and absent-port example | 19.7–19.8 |
| Invalid capacity/limiter config | Positive-integer configuration parser | Abort lifespan startup | Setting name only; no environment dump | Property 28 | 21.17 |
| Invalid user ID | Shared helper/FastAPI validation | HTTP 422 before backend access | Standard validation response | Properties 5–6 | 11.4, 11.8–11.9 |
| Unsupported lookback | FastAPI integer parser and equality check | HTTP 422 before query/time capture | Standard validation response | Property 23 and omitted/5 examples | 18.1–18.3 |
| Invalid burst count | FastAPI bounds | HTTP 422 before limiter/state change | Standard validation response | Property 28 | 21.12 |
| Mutation budget exhausted | Token reservation before state method | HTTP 429; integer `Retry-After`; no mutation | Stable generic rate-limit detail | Property 27 and read-route examples | 21.13–21.15 |
| Readiness backend/model failure | Shared readiness function | HTTP 503 | `service_not_ready` and generic message only | Local/AWS fake examples | 20.3–20.6, 20.9–20.10 |
| AWS prediction query failure | SDK/invariant exception boundary | HTTP 503 | `feature_store_unavailable` and generic message only | Hostile SDK-message examples | 20.7–20.10 |
| AWS SDK failure detail | `logger.exception` | Record structured operation/mode/type/correlation context server-side | Never include raw exception, resource, URL, ARN, credential, or trace | Log and response assertions | 20.8–20.9 |
| Unexpected DynamoDB pagination | `LastEvaluatedKey` in six-key query | Log invariant failure and return safe 503 | Generic feature-store error | Capturing fake example | 15.2–15.4, 20.7–20.9 |
| Bad base64/UTF-8/JSON/recursion/schema/time | Per-record poison boundary | Send one bounded envelope and continue valid records | Dashboard shows escaped preview/reason | Properties 13–16 plus recursion example | 14 |
| DLQ send failure | SQS client exception | Return poison sequence in ordered failures | No payload in Lambda response | Properties 14 and 16 | 14.17–14.18 |
| DynamoDB bucket write failure | Non-conditional SDK error or conflict retry exhaustion | Return every current-batch sequence for that bucket and continue others | Structured server log only | Properties 10–12 | 13.1–13.6 |
| Invalid sequence string | Strict `pad_seq` parser | Raise `ValueError` before watermark comparison/write | Internal failure, no malformed state | Property 20 | 16.1–16.5 |
| Expired/capacity local bucket | Operation-start cleanup and insertion guard | Physically remove expired; deterministically evict one unexpired oldest-expiry key | Aggregate stats only | Property 26 | 21.9–21.11 |
| Invalid load-test arguments | `argparse` plus semantic validation | Usage error before any send | CLI diagnostic | Edge-case tests | 4.9 |
| Stage/check/API/SDK benchmark failure | Orchestrator exception | Stop, clean temp file, preserve destination, exit non-zero | No partial report | Failure-injection examples | 4.1, 4.7 |
| Invalid/empty report result | Schema/empty validation | Raise `ValueError`; no replacement | Test/CLI diagnostic | Property tests and empty example | 5.13 |
| Corrupt/ambiguous report block | Strict extractor | Fail documentation check | File diagnostic | Extractor examples | 5.10–5.12, 6.1 |
| Unmeasured/unlinked claim | Docs scanner | Fail offline suite with file, line, value | CI diagnostic | Temporary file examples | 6.2–6.4 |
| Missing optional `notes/` | Discovery sees no directory | Scan zero note files and continue | None | Clean-checkout example | 6, 9.7–9.8 |
| TestClient deprecation | Warning-as-error filter | Fail API suite | Warning location | API TestClient regression | 23.5 |
| Dependency vulnerability | Separate `pip-audit --strict` | Fail audit job | Package and advisory ID in CI | Network-using audit gate | 23.8–23.9 |
| Constraint resolution/lint/coverage/build failure | Dedicated CI command | Fail relevant job and overall workflow | CI command output | Repository config plus actual jobs | 23.1–23.13 |
| Render sleep/restart | Platform lifecycle | New process starts empty, applies one deterministic seed | Dashboard notice and generation/start metadata | Manual cold-start acceptance | 21.1–21.6, 22.2–22.7 |

## Security and Privacy

### IAM and deployment boundaries

- Every synthesized identity/resource statement is inspected for wildcard resources. Resource-policy Allows additionally reject wildcard principals. The TLS Deny wildcard principal is allowed because its effect is Deny and its resource is the exact topic. (Requirements 2.6–2.7, 3)
- The CDK auto-delete role alone receives bucket-emptying access on the exact bucket and object ARNs. The API and stream consumer receive no model-deletion permission. (Requirement 1.3)
- The alarm topic allows only CloudWatch service publish to the exact topic with the deployment account condition. Email remains command-line CDK context and never repository data. (Requirement 2)
- Render receives no AWS credentials, resource names, account identifiers, secret values, generated URL, email, or persistent data service. Its Blueprint selects Local Mode explicitly. (Requirements 19.4–19.5, 22.7, 22.9)

### Untrusted input and public output

- Event JSON is bounded by strict base64/UTF-8/JSON/schema/time stages. Parser recursion stays within one-record isolation. (Requirements 11, 14)
- DLQ diagnostics retain a digest and small escaped preview rather than a complete large source. Dashboard rendering escapes the complete displayed values. (Requirements 9.12, 14.7–14.20)
- Model artifacts are non-executable JSON with exact dimensions, finite numeric values, and serving metadata. (Requirements 8, 17, 18.9)
- Public 503/readiness bodies are fixed schemas independent of SDK exception content. Detailed failures stay in server logs. (Requirement 20.6–20.9)
- Demo memory and mutation work are bounded. One worker prevents divergent state copies; one global token bucket limits all mutation endpoints while leaving read paths available. (Requirements 19.7–19.9, 21)
- Benchmark reports use field allowlists and exclude endpoints, account IDs, ARNs, credentials, and test user IDs. Environment notes are escaped structurally and operators are told not to enter identifiers. (Requirements 4.4–4.6, 5.12)

## Deployment and Manual Acceptance Boundaries

### Render

Automation ends after repository/CI verification of the Blueprint, Docker image build, launcher behavior, API tests, and runbook text. An authorized operator must connect GitHub to Render, create/sync the Blueprint, select the Free service, wait through first cold start, execute every route/state/rate-limit acceptance item, and record the generated URL. Only then may the operator edit GitHub Homepage and Devpost. Until that point, the repository contains no account-specific Render URL. Later Always-On migration changes only the Blueprint plan. (Requirements 19, 22)

### AWS

Automation ends after CDK synthesis, fakes, report/load-test tests, and documentation tests. An authorized operator with AWS CLI/CDK CLI, credentials, email control, and cost approval must deploy, confirm SNS, upload the regenerated model, host the AWS-mode API in-region, force an alarm notification, run the real combined benchmark, review and commit `RESULTS.md` with exact linked claims, stop the host, destroy the stack, confirm absence, and remove confirmed leftover log groups. (Requirements 1–8)

Neither manual workflow is marked complete by this design or by implementation tests.

## Testing Strategy

### Test layers

1. **Example-based unit tests** cover fixed CDK resources/policies, route status and response schemas, model startup compatibility, UI wording/escaping, Blueprint/Docker structure, report methodology, CLI compatibility, atomic-write failures, dependency declaration consistency, and documentation diagnostics.
2. **Property-based tests** implement the 30 properties above with Hypothesis. They cover pure functions and bounded in-memory state, not external services or expensive training. Each property has one test, at least 100 examples in CI, no per-example deadline, deterministic CI generation, and no Hypothesis database.
3. **Offline integration tests** run the real stream processor against strict in-memory fakes, the FastAPI lifespan/routes against isolated app state, CDK synthesis, report extraction/rendering, local end-to-end flow, and one deterministic default training subprocess. AWS and Render network access are blocked.
4. **Static/repository tests** parse `render.yaml`, Dockerfile/launcher, CI topology, dependency ranges, docs terminology, optional notes, tracked public specs, and README's exact collected count.
5. **CI-only external/build gates** run pip-audit in a separate network-using job and build the Docker image once without starting it.
6. **Manual acceptance** alone covers actual Render cold start/URL/publication and actual AWS notification/benchmark/teardown.

### Property-test configuration

- Library: Hypothesis, declared in both development dependency surfaces.
- Location: `tests/property/`, with strict helpers in `tests/property_helpers.py`.
- CI profile: `derandomize=True`, `max_examples>=100`, `deadline=None`, `database=None` when `CI=true`.
- Time-dependent strategies use injected fake clocks and never sleep.
- Collection sizes are bounded so the complete property suite has a 60-second subprocess timeout on both Python 3.11 and 3.12.
- Every test docstring contains `Feature: pipeline-hardening, Property N: <property title>` and `Validates: Requirements ...`.
- A suite metadata test verifies exactly one marked test for every design property and fails on missing imports, skipped dependencies, missing tags, or duplicate property numbers.

### Strict fake design

The DynamoDB fake passes keys and expression values through boto3 `TypeSerializer` before any mutation, implements conditional watermark semantics and bounded `BETWEEN` queries, and returns defensive snapshots. The SQS fake checks final UTF-8 byte length and every code point before capture. Failure schedules and clocks are explicit inputs. Properties 29 and 30 verify the fake boundaries themselves. (Requirements 10.3–10.5)

### API and UI tests

API tests use a FastAPI/Starlette stack above the fixed TestClient deprecation and make the known warning an error. They verify 307 root behavior without following redirects, dependency-free liveness, local/AWS readiness and exact `/health` alias behavior, safe 503 bodies, pre-query validation, fixed score/window schema, reset visibility by mode, and read availability under mutation throttling. Dashboard tests scan forbidden probability wording, fixed-window controls, Render reset notice, metadata use, and complete HTML escaping. (Requirements 11.8–11.9, 14.19, 18, 20, 21)

### Infrastructure and documentation tests

CDK tests synthesize with and without alarm email and reject invalid emails/shard counts. They assert bucket auto-delete, unchanged bucket controls, one shard, table TTL, all alarm resources/actions/policies/outputs, and every policy location. Documentation tests enforce report canonicality/claims, terminology, limitations, no active Vercel target, URL/manual boundaries, sequence migration warning, and optional notes behavior. (Requirements 1–9, 13.7–13.10, 15.14–15.15, 16.6–16.7, 22)

### CI commands and acceptance threshold

The matrix runs every offline test exactly once on Python 3.11 and 3.12: the property selection under the 60-second coverage subprocess, then the complementary non-property selection, followed by coverage combine/report. Coverage records all first-party Python packages and fails below 80%; Ruff checks first-party code and tests; `pip check` catches resolver inconsistencies. Separate jobs run strict pip-audit and one Docker build. The README test count is updated only after the final `pytest --collect-only -q`; no count is estimated in this design. (Requirements 8.7, 9.1, 10, 23)

## Requirement Traceability

| Criteria | Design mechanism | Verification |
| --- | --- | --- |
| 1.1–1.4 | CDK bucket auto-delete with retained versioning/SSE/public block/SSL and exact provider role grants | Template assertions; manual upload/destroy |
| 2.1–2.4 | One topic, actions on three alarms, conditional single email subscription | With/without-context templates |
| 2.5 | Pure required-predicate email validator | Property 4; invalid synthesis examples |
| 2.6–2.8 | TLS deny, account-scoped CloudWatch allow, no SNS encryption in this design | Topic-policy and KMS-absence assertions |
| 2.9–2.12 | Context-only value, no persisted key, ARN output, complete variant tests | Config scan and template suite |
| 3.1–3.4 | Complete policy iterator and wildcard rules | Synthetic policy fixtures plus both real templates |
| 4.1–4.5 | Post-success reporting, complete metadata, combined DLQ-before-ramp orchestration | Mocked call/order/result tests |
| 4.6 | Fixed Run_Result allowlists | Exact key-set tests |
| 4.7 | Temporary sibling, flush, atomic replace | Failure-injection preservation tests |
| 4.8–4.9 | Legacy console branches and pre-client argument validation | Captured stdout and no-send edge cases |
| 5.1 | Pure renderer module | Forbidden-access test |
| 5.2–5.6 | Canonical renderer and unavailable formatter | Properties 1–2 |
| 5.7–5.9 | Fixed methodology and optional DLQ section | Required-text/pass/fail examples |
| 5.10–5.12 | Canonical embedded JSON, extractor, structural escaping | Properties 1–3 |
| 5.13 | Empty-result rejection | ValueError edge example |
| 6.1–6.5 | Extract/re-render check and exact same-line-linked decimal claims; optional notes | Canonical/edited/CRLF/docs fixtures in offline suite |
| 7.1–7.7 | Ordered authorized AWS runbook, alarm command, costs/log cleanup, prerequisites | README structure tests and manual AWS acceptance |
| 8.1–8.3 | One default regeneration, metadata-rich artifact, same-run metrics | Timed training consistency integration |
| 8.4–8.6 | README/artifact comparisons with exact tolerances | Parser and perturbation tests |
| 8.7–8.8 | Offline 60-second run and JSON loader acceptance | CI timeout and from_dict/from_json smoke |
| 9.1–9.4 | Exact collected count and corrected policy/teardown/alarm text | Repository documentation tests |
| 9.5–9.8 | Complete poison/delivery wording and optional notes/link correction | Public docs scan with conditional notes discovery |
| 9.9–9.10 | Required product/store terms and forbidden overclaims | File/line scanner |
| 9.11–9.16 | Required limitations, preview/digest/retention/TTL/score wording, probability ban | Docs/dashboard scans and violating fixtures |
| 9.17 | Complete tracked Public_Spec_Set | Git repository-state check |
| 10.1–10.3 | Hypothesis declarations, complete tagged suite, offline strict fakes | Dependency/suite/isolation checks |
| 10.4–10.5 | Serializer-backed Dynamo fake and byte/repertoire SQS fake | Properties 29–30 |
| 10.6–10.9 | Deterministic 100-example no-deadline profile, timeout, docstrings | Active-settings and suite-metadata tests |
| 10.10–10.12 | Cache ignore, required two-version jobs, injected clocks/no sleep | Repository/CI config tests and fake-clock fixtures |
| 11.1–11.6 | Total exact idempotent shared validator | Property 5 |
| 11.7 | Invalid-line continuation | Property 7 |
| 11.8–11.9 | Shared user helper and pre-query API rejection | Property 6 |
| 12.1–12.4, 12.6–12.7 | Independent ordered aggregation oracle | Property 8 |
| 12.5–12.6 | Permutation comparison of guaranteed fields | Property 9 |
| 13.1–13.3 | Lowest-failure one-shard replay convergence | Property 10 |
| 13.4 | Complete duplicate snapshot identity | Property 11 |
| 13.5–13.6 | Exact current-batch failed-bucket IDs | Property 12 |
| 13.7–13.8 | One provisioned shard and constructor guard | CDK template and invalid-count examples |
| 13.9–13.10 | Shard-scoped warning and future prerequisites | Public docs tests |
| 14.1–14.3 | Batch-captured injected processing time and unit/future checks | Property 13 |
| 14.4–14.6 | Mixed valid/poison isolation | Property 14 |
| 14.7–14.8 | Text/fallback complete-or-prefix preview | Property 15 |
| 14.9–14.10 | Recursion and MAX timestamp isolation | Deep example and Properties 13/15 |
| 14.11–14.16 | Complete bounded digest/preview envelope and SQS safety | Property 15 and strict fake |
| 14.17–14.18 | Failed send IDs and redelivery identity | Properties 14 and 16 |
| 14.19–14.20 | Full UI escaping, no raw/oversized payload | Dashboard examples and Property 15 |
| 14.21 | Positive integer epoch-second producers | Frozen-clock producer examples |
| 15.1–15.4 | Inclusive lower/upper Query with Limit 6 and future exclusion | Property 17 plus API expression spy |
| 15.5–15.11 | Inclusive active-minute feature oracle and finite vector | Property 18 |
| 15.12–15.13 | 59-second overcount bound across all offsets | Property 17 plus explicit offsets 0–59 |
| 15.14–15.15 | Exact window/overcount and TTL-cleanup wording | API/docs text assertions |
| 15.16–15.19 | Late/out-of-order/future event-time visibility | Property 19 |
| 15.20 | Current-minute future approximation wording | Public docs test |
| 15.21 | Exact expiry formula | Property 19 |
| 15.22 | DynamoDB `expires_at` TTL | CDK template assertion |
| 16.1–16.5 | Strict 129-width sequence padder | Property 20 and constant assertion |
| 16.6–16.7 | Destructive table recreation and no mixed migration | README tests |
| 17.1–17.3, 17.6 | Finite/non-finite numerical scoring contract | Property 21 |
| 17.4–17.5 | Required artifact/metadata validation and JSON round trip | Property 22 |
| 18.1–18.2 | Omitted and explicit-five fixed lookback | API examples |
| 18.3 | Non-five pre-query rejection | Property 23 |
| 18.4–18.8 | Fixed dashboard, conversion_score schema, no probability wording, honest docs | API/UI/docs tests |
| 18.9 | Exact serving metadata compatibility | Property 22 |
| 18.10–18.11 | Sanitized pre-serve startup failure and complete offline API suite | Lifespan/log examples and suite check |
| 19.1–19.6 | Root one-service free Docker Blueprint with explicit safe env and plan-only upgrade | YAML structure tests |
| 19.7–19.8 | Validated PORT or local 8000 fallback, host 0.0.0.0, one worker | Property 24 and absent-env example |
| 19.9–19.10 | Non-root Docker user and parsed offline verification | Dockerfile/launcher tests |
| 20.1–20.2 | Exact redirect and dependency-free liveness | API examples with exploding dependencies |
| 20.3–20.5 | Mode-specific readiness and exact `/health` alias | Local/AWS ready/fail paired examples |
| 20.6–20.9 | Stable safe error schemas and structured server logs | Exact response/log tests with hostile exceptions |
| 20.10 | Complete root/dashboard/health/mode/failure coverage | API suite metadata/execution |
| 21.1 | One process-owned in-memory state | Architecture and Render config check |
| 21.2–21.3 | Fixed idempotent startup seed | Property 25 |
| 21.4 | Visible Render reset notice | Dashboard test |
| 21.5–21.8 | Local reset and AWS endpoint visibility rules | Mode/config API examples |
| 21.9–21.11 | Physical expiry, hard caps, deterministic eviction | Property 26 |
| 21.12 | Pre-mutation burst validation | Property 28 |
| 21.13–21.14 | Shared token budget, 429, Retry-After, unchanged state | Property 27 |
| 21.15 | Read endpoints bypass limiter | Exhausted-budget API examples |
| 21.16 | Injected clock and no sleep | Fake-clock fixtures and sleep blocker |
| 21.17 | Positive configuration validation | Property 28 |
| 22.1–22.2 | GitHub/Blueprint/Free deployment and cold-start instructions | README runbook tests |
| 22.3 | Complete public endpoint/state/rate-limit acceptance | Manual Render checklist |
| 22.4–22.7 | Post-acceptance publication, authorization, free limitations, fake/no-persistence wording | Runbook order/content tests |
| 22.8–22.10 | No active Vercel target, no premature URL, accepted URL labeled Local Mode | Public docs scanner and conditional fixtures |
| 23.1–23.4 | Shared hash-free compatible constraints and synchronized direct ranges | Dependency parser tests and two-version installs |
| 23.5 | Compatible Starlette floor and warning regression | Warning-as-error API test |
| 23.6 | Ruff over first-party/tests | Workflow parser and actual check |
| 23.7 | First-party line coverage >=80% | Coverage config/report gate |
| 23.8–23.9 | Separate strict network-using pip-audit | Dedicated CI audit job |
| 23.10 | Functional network/service isolation | Socket blocker and no service configuration |
| 23.11 | One non-matrix build-only Docker job | Workflow parser and Docker build |
| 23.12–23.13 | Complete required 3.11/3.12 suite and fail-closed aggregate gates | Matrix/workflow topology plus CI results |
