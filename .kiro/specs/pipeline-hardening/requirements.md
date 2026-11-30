# Requirements Document

## Introduction

This specification hardens and completes the public Kiroween repository for the **Real-Time Feature Engineering & Online Inference Pipeline**. The system combines a single-shard AWS ingestion path (Kinesis → Lambda → DynamoDB minute buckets with an SQS DLQ), a FastAPI inference service, an offline local backend, a Docker image, and AWS CDK infrastructure.

The feature now covers the whole submission rather than only the original infrastructure findings:

1. Safe AWS teardown, alarm delivery, and complete synthesized-policy checks.
2. Reproducible AWS benchmark evidence and documentation integrity.
3. Deterministic model regeneration, a fixed five-minute serving contract, and honest score terminology.
4. Event-time validation, bounded minute-bucket queries, replay idempotency, poison isolation, and the full documented Kinesis sequence-number width.
5. A bounded public demo on Render Free, including health endpoints, deterministic ephemeral state, reset behavior, and abuse controls.
6. Stable dependencies, Docker-build verification, linting, coverage, dependency auditing, and property-based tests on Python 3.11 and 3.12.
7. Public documentation that states the system's limits and separates the Render in-memory demo from the AWS deployment path.

### Verified baseline

- The GitHub Homepage currently points to `https://realtime-elt-pipeline-project.vercel.app`; both `/` and `/health` currently return HTTP 500 with `FUNCTION_INVOCATION_FAILED`.
- The Repository has no Vercel manifest and no alternative hosting manifest.
- Render supports a root `render.yaml` Blueprint and Dockerfile-based web services. Render Free services may sleep and restart, and a Render web process must bind the assigned `PORT`.
- The current 65-test offline suite passes on Python 3.11 and Python 3.12 in public CI.
- The Default_Training_Run prints 87,119 train samples, 21,786 test samples, and test AUC 0.7408. The current Bundled_Model predates the current training code and must be regenerated rather than treated as authoritative.
- `validate_event` currently accepts timestamps that are invalid for serving, and the stream path lacks a processing-time future bound.
- DynamoDB queries currently have no upper minute bound, and the public API permits lookbacks that disagree with the five-minute model.
- The current DLQ envelope can retain an excessive raw payload, and JSON escaping can make the final SQS body much larger than the source text.
- Kinesis documents decimal sequence numbers as `0|([1-9]\d{0,128})`, which permits 129 digits. The current 128-character padding contract is too narrow.
- Only `.config.kiro` and `requirements.md` from this feature spec are currently public. The final submission must also track the reviewed `design.md` and `tasks.md`.
- The local machine has no AWS CLI or CDK CLI, and the Docker daemon is stopped. Repository tests and implementation validation therefore remain independent of local AWS and Docker services; the public CI Docker build and the manual deployment check provide the remaining evidence.

### Decisions recorded by this revision

- Render Free replaces the broken Vercel deployment. Free-tier sleep, cold starts, and in-memory resets are accepted and must be visible to users. Moving to Render Always-On later requires a plan change, not a code change.
- The Render demo uses only the existing in-memory backend. This feature adds no Redis, PostgreSQL, persistent disk, or other Render data service.
- The model consumes exactly a five-minute feature window and predicts a relative first-purchase conversion score for the next ten minutes. The output is not a calibrated probability.
- DynamoDB minute buckets provide an approximate five-minute window. The oldest included minute can add at most 59 seconds of older events; exact second-level storage is not added for this deadline-bound feature.
- The AWS ingestion deployment remains exactly one Kinesis shard. Sequence-number watermarking is shard-scoped, so reshard-safe idempotency requires a future design based on shard identity or producer event IDs.
- The stored sequence watermark width changes from 128 to 129. Existing DynamoDB tables must be recreated before deploying the new format; this demo stack has destructive deployment and no migration path.
- DLQ records retain a small escaped preview, a SHA-256 digest, and a truncation flag rather than an enormous raw payload.
- `RESULTS.md` remains generated only by one authorized manual AWS run. No implementation task creates a placeholder report or types benchmark values by hand.
- Render account connection, Render URL creation, GitHub Homepage changes, Devpost changes, AWS deployment, benchmark execution, SNS confirmation, and cost approval remain manual user actions.

### Constraints

- `shared/features.py` remains the single source of truth for event schema, user ID validation, bucket boundaries, feature aggregation, and model vector construction.
- Model artifacts remain validated JSON. Pickle and other executable serialization formats are excluded.
- No synthesized policy statement uses `Resource: "*"`.
- Functional tests run without AWS credentials and without calls to AWS or Render. A dependency-audit CI step may access an advisory service and remains isolated from the functional test jobs.
- AWS CDK code remains Python.
- The existing test suite is extended rather than weakened.
- Public deployment configuration contains no secret value, account identifier, generated service URL, or personal email address.
- No automated action changes a Render account, GitHub repository metadata, Devpost metadata, or an AWS account.

### Out of scope

- Persistent storage for the Render Free demo.
- Exact second-level sliding-window storage.
- Multi-shard or reshard-safe idempotency.
- Automatic Render, GitHub Homepage, Devpost, or AWS account changes.
- Hosting the AWS-mode FastAPI service on Render as part of this feature; the AWS API host remains a separate operator decision.
- Calibrating the conversion score against real-world outcomes.
- Adding mypy while the existing codebase remains substantially untyped.

## Glossary

- **Repository**: This Git repository, including application code, infrastructure code, tests, documentation, dependency declarations, CI configuration, and `.kiro/specs/pipeline-hardening/`.
- **Public_Documentation**: Public-facing text in `README.md`, tracked files under `notes/`, `api/dashboard.html`, API response field descriptions, and deployment instructions.
- **Public_Spec_Set**: `.kiro/specs/pipeline-hardening/.config.kiro`, `requirements.md`, `design.md`, and `tasks.md`.
- **README**: `README.md` at the Repository root.
- **Notes_Docs**: Markdown files under `notes/` when the directory exists.
- **Pipeline_Stack**: The AWS CDK stack `RealtimePipelineStack` in `infra/pipeline_stack.py`, deployed as `RealtimeFeaturePipeline` by `infra/app.py`.
- **Model_Bucket**: The versioned S3 bucket `ModelArtifactsBucket` in the Pipeline_Stack.
- **Teardown_Function**: The CDK-managed function that empties the Model_Bucket during stack deletion.
- **Pipeline_Alarms**: The CloudWatch alarms for consumer Lambda errors, Kinesis iterator age, and visible DLQ messages.
- **Alarm_Topic**: The SNS standard topic that receives actions from every Pipeline_Alarm.
- **Alarm_Email**: An optional email address supplied at deployment through the CDK context key `alarm_email`.
- **Template_Policy_Statement**: A statement in an `AWS::IAM::Policy`, `AWS::IAM::ManagedPolicy`, `AWS::S3::BucketPolicy`, `AWS::SQS::QueuePolicy`, or `AWS::SNS::TopicPolicy` resource, or in an inline `Policies` entry of an `AWS::IAM::Role`, in a template synthesized from the Pipeline_Stack.
- **Infra_Test_Suite**: Offline CDK template tests in `tests/test_infra.py`.
- **Load_Test_Script**: `scripts/load_test.py`.
- **Stage_Result**: Measurements for one load-test stage: target events per second; records sent, accepted, failed, and throttled; achieved events per second; PutRecords p50 and p99 latency; and, when the API is probed, client round-trip mean and p99 latency, server inference mean and p99 latency, and mean feature freshness. Latency and freshness values use milliseconds.
- **DLQ_Check_Result**: Valid events sent, events counted in DynamoDB, whether the test Poison_Pill was found in the DLQ, and the pass or fail outcome.
- **Environment_Note**: Optional operator text describing the benchmark environment without resource identifiers, endpoint URLs, credentials, or account data.
- **Run_Metadata**: Run start time in UTC, AWS region, open stream shard count, target rates, stage duration, simulated user count, worker count, API probe sample count, and optional Environment_Note.
- **Run_Result**: One Run_Metadata value, zero or more Stage_Results, and at most one DLQ_Check_Result.
- **Report_Renderer**: The pure function that converts a Run_Result to Benchmark_Report text.
- **Report_Extractor**: The function that extracts and validates the Run_Result embedded in Benchmark_Report text.
- **Benchmark_Report**: The generated Markdown document committed as `RESULTS.md` at the Repository root after the authorized AWS benchmark.
- **Latency_Claim**: A number followed directly or after one space by `ms`, `milliseconds`, or `毫秒` in the README or a Notes_Docs file. Identifier names such as `inference_latency_ms` are not Latency_Claims.
- **Docs_Consistency_Tests**: Offline tests that verify Benchmark_Report canonicality and tie every public Latency_Claim to a measured value.
- **Training_Script**: `scripts/train_model.py`.
- **Default_Training_Config**: 3,000 synthetic users, 7,200 seconds, seed 7, a five-minute feature lookback, a 600-second label horizon, samples every 120 seconds, a 0.8 time-based train fraction, balanced class weights, and no probability calibration.
- **Default_Training_Run**: Execution of the Training_Script with Default_Training_Config and no input event file.
- **Bundled_Model**: The committed JSON artifact `models/model.json`.
- **Training_Consistency_Test**: An offline test that compares the Default_Training_Run with the Bundled_Model and the README training figures.
- **Model_Artifact**: A JSON logistic-regression artifact accepted by `LogisticModel.from_dict`.
- **Artifact_Metadata**: Model_Artifact metadata containing schema version, feature lookback, label horizon, synthetic-data marker, training seed, training configuration, model version, and test metrics.
- **Model_Scorer**: `LogisticModel` in `shared/model.py`.
- **MODEL_FEATURES**: The fixed ordered feature-name tuple in `shared/features.py` used by training and serving.
- **Linear_Score**: `intercept + Σ coefficient × (x − mean) / scale` for a model input vector.
- **Conversion_Score**: The bounded logistic output in `[0, 1]` representing relative first-purchase propensity during the next 600 seconds on synthetic data; Conversion_Score is not a calibrated probability.
- **API**: The FastAPI application in `api/app.py`.
- **Prediction_API**: `GET /predict/{user_id}` in `api/app.py`.
- **Fixed_Lookback**: Exactly five minutes.
- **Window_Metadata**: Public API metadata stating `minute-bucketed approximate 5-minute window` and a maximum oldest-minute overcount of 59 seconds.
- **Event_Validator**: `validate_event` in `shared/features.py`.
- **USER_ID_PATTERN**: The shared regular expression `^[A-Za-z0-9_\-:.]+$`, combined with a length range of 1 through 128 characters.
- **Valid_Event**: A JSON object accepted by the Event_Validator with exactly the normalized keys `user_id`, `event_type`, and `timestamp`.
- **MAX_TIMESTAMP**: 253402300799, the Unix time for `9999-12-31T23:59:59Z`.
- **Processing_Time**: The integer epoch second supplied by an injectable Process_Clock when a stream batch is handled.
- **Query_Time**: The integer epoch second captured once from Process_Clock at the start of one Prediction_API request.
- **Allowed_Future_Skew**: 300 seconds after Processing_Time.
- **Millisecond_Timestamp**: An epoch timestamp expressed in milliseconds, including `Processing_Time × 1000`, where the event contract requires epoch seconds.
- **Late_Event**: A Valid_Event whose timestamp is earlier than the exact five-minute cutoff at Processing_Time.
- **Future_Bucket**: A Bucket whose `window_min` is greater than `Query_Time // 60`.
- **Poison_Pill**: A Kinesis record that fails strict base64 decoding, UTF-8 decoding, JSON parsing, Event_Validator validation, or stream-ingress event-time validation.
- **Payload_Digest_Input**: Strictly base64-decoded record bytes when decoding succeeds, or the UTF-8 encoding of the received base64 text when strict base64 decoding fails.
- **Payload_Preview**: At most 4,096 Unicode code points of decoded payload text or a `<base64:...>` fallback representation.
- **Payload_Digest**: The 64-character lowercase hexadecimal SHA-256 digest of Payload_Digest_Input.
- **DLQ_Envelope**: An ASCII-safe JSON message containing a sanitized reason, Payload_Preview, Payload_Digest, a truncation flag, sequence number, partition key, source ARN when available, and receive time.
- **SQS_Allowed_Characters**: U+0009, U+000A, U+000D, U+0020 to U+D7FF, U+E000 to U+FFFD, and U+10000 to U+10FFFF.
- **Bucket**: One aggregate keyed by `(user_id, window_min)`, where `window_min = timestamp // 60`.
- **Active_Bucket**: A Bucket whose minute lies inclusively between `(Query_Time − 300) // 60` and `Query_Time // 60`.
- **Bucket_Aggregator**: `aggregate_batch_by_bucket` in `shared/features.py`.
- **Feature_Builder**: `build_sliding_window_features` and `to_model_input` in `shared/features.py`.
- **Query_Boundary**: The inclusive lower minute `(Query_Time − 300) // 60` and upper minute `Query_Time // 60` for the fixed serving window.
- **Stream_Consumer**: `lambda_handler` in `lambda_fn/lambda_function.py`, together with the DynamoDB and SQS clients used by the handler.
- **Kinesis_Redelivery**: Lambda retry behavior in which delivery resumes at the lowest reported sequence-number failure and includes every later record from the same shard.
- **Sequence_Padder**: `pad_seq` in `lambda_fn/lambda_function.py`.
- **SEQ_WIDTH**: 129, the supported decimal width for documented Kinesis sequence numbers.
- **DLQ**: The standard SQS queue `PoisonPillDlq`, configured with 14-day retention, that receives Poison_Pills and exhausted batches.
- **Render_Blueprint**: The root `render.yaml` file that declares the Render deployment.
- **Render_Web_Service**: The single Docker web service declared by the Render_Blueprint.
- **Render_Free_Plan**: Render's free web-service plan, which may suspend an inactive process and later start a new process with empty in-memory state.
- **Render_Assigned_Port**: The integer supplied in the `PORT` environment variable by Render; local execution defaults to port 8000 when `PORT` is absent.
- **Container_Runtime**: The non-root Docker process that starts the FastAPI application.
- **Local_Mode**: API execution with `LOCAL_MODE=true`, using the in-process Kinesis, DynamoDB, and SQS implementations.
- **AWS_Mode**: API execution against operator-provided AWS resources.
- **Local_Backend**: The bounded in-process Kinesis, DynamoDB, and SQS implementation in `api/local_backend.py`.
- **Public_Demo**: The Local_Mode service deployed through the Render_Blueprint.
- **Health_API**: The root redirect and `GET /health/live`, `GET /health/ready`, and `GET /health` compatibility routes in the API.
- **AWS_Readiness_Probe**: One DynamoDB query with a fixed health-check partition key, `Limit=1`, no pagination, bounded connection/read timeouts, and at most one SDK attempt.
- **Public_Error**: A stable client response containing a documented error code and generic message without credentials, resource names, ARNs, endpoint URLs, stack traces, or raw SDK exception text.
- **Process_Clock**: An injectable source of wall-clock seconds used by the Local_Backend, Stream_Consumer event-time checks, and Demo_Rate_Limiter.
- **Seed_State**: For `demo-user-1`, six `view` events and two `click` events, no purchase event, all stamped with the integer Process_Clock time at seed application.
- **Local_Demo_State**: In-memory Local_Mode buckets, archive records, DLQ messages, counters, sequence state, and rate-limit state.
- **Local_Bucket_Limit**: A configurable positive cap with a default of 5,000 retained local DynamoDB Buckets.
- **Local_Archive_Limit**: A configurable positive cap with a default of 1,000 retained local stream archive entries.
- **Local_DLQ_Limit**: A configurable positive cap with a default of 200 retained local DLQ messages.
- **Demo_Burst_Limit**: A maximum of 500 events in one demo burst request.
- **Demo_Mutation_Endpoints**: Local demo POST endpoints for one event, a burst, a poison record, replay testing, and reset.
- **Demo_Read_Endpoints**: Root, dashboard, health, prediction, and local statistics endpoints.
- **Demo_Rate_Limiter**: A process-local limiter shared by Demo_Mutation_Endpoints, configurable by positive request-count and window-second values, with defaults of 60 requests per 60 seconds.
- **Demo_API**: The FastAPI demo endpoints and Local_Backend behavior.
- **Dashboard**: `api/dashboard.html` served by `GET /dashboard`.
- **Render_Runbook**: The README procedure for authorized Render deployment and manual acceptance.
- **Property_Test_Suite**: Hypothesis-based tests under `tests/` that exercise generated input domains without AWS credentials or network access.
- **API_Test_Suite**: Offline tests that exercise API routes, response schemas, health behavior, and public error handling with local or fake backends.
- **Offline_Test_Suite**: All functional, property, infrastructure, documentation, training, and repository-structure pytest tests that require no service endpoint or credential.
- **CI**: `.github/workflows/ci.yml` and the GitHub Actions jobs declared by the workflow.
- **Dependency_Constraints**: A committed, hash-free, cross-platform constraints strategy used by runtime, development, Docker, and CI dependency installation on Python 3.11 and 3.12.
- **First_Party_Python**: Python modules under `api/`, `infra/`, `lambda_fn/`, `scripts/`, and `shared/`.

## Requirements

### Requirement 1: Clean stack teardown after model uploads

**User Story:** As a developer who uploaded a model to the Model_Bucket, I want `cdk destroy` to delete the complete stack, so that a demo deployment leaves no billable model-storage resources.

#### Acceptance Criteria

1. WHEN the Pipeline_Stack is deleted, THE Pipeline_Stack SHALL delete every object version and every delete marker in the Model_Bucket before CloudFormation deletes the Model_Bucket.
2. THE Pipeline_Stack SHALL keep versioning, SSE-S3 encryption, blocking of all public access, and SSL enforcement enabled on the Model_Bucket.
3. THE Pipeline_Stack SHALL grant Model_Bucket emptying permissions only to the Teardown_Function role and only on the Model_Bucket ARN and Model_Bucket object ARNs.
4. THE Infra_Test_Suite SHALL assert from the synthesized template that the Teardown_Function empties the Model_Bucket on stack deletion and that the controls in criterion 2 remain enabled.

### Requirement 2: Alarm notifications through one SNS topic

**User Story:** As an operator, I want alarm notifications sent to an email address selected at deploy time, so that consumer errors, stream lag, and DLQ messages are visible without committing personal data.

#### Acceptance Criteria

1. THE Pipeline_Stack SHALL create exactly one Alarm_Topic.
2. THE Pipeline_Stack SHALL set the Alarm_Topic as the alarm action for each Pipeline_Alarm.
3. WHERE an Alarm_Email is supplied, THE Pipeline_Stack SHALL create exactly one email-protocol subscription from the Alarm_Email to the Alarm_Topic.
4. WHEN synthesis runs without an Alarm_Email, THE Pipeline_Stack SHALL create the Alarm_Topic and all alarm actions with zero email subscriptions.
5. IF an Alarm_Email contains whitespace, contains other than one `@`, has an empty local part, or has no `.` after `@`, THEN THE Pipeline_Stack SHALL fail synthesis with an error naming the `alarm_email` context key.
6. THE Pipeline_Stack SHALL attach an Alarm_Topic policy that denies `sns:Publish` requests sent without TLS.
7. THE Pipeline_Stack SHALL allow the `cloudwatch.amazonaws.com` service principal to call `sns:Publish` on the exact Alarm_Topic ARN with `aws:SourceAccount` restricted to the deployment account.
8. IF server-side encryption is enabled for the Alarm_Topic, THEN THE Pipeline_Stack SHALL use a customer-managed KMS key whose policy allows `cloudwatch.amazonaws.com` to call `kms:Decrypt` and `kms:GenerateDataKey*`.
9. THE Pipeline_Stack SHALL obtain the Alarm_Email only from the CDK context key `alarm_email`.
10. IF `cdk.json` or `cdk.context.json` defines `alarm_email`, THEN THE Infra_Test_Suite SHALL fail.
11. THE Pipeline_Stack SHALL output the Alarm_Topic ARN as `AlarmTopicArn`.
12. THE Infra_Test_Suite SHALL verify criteria 1 through 7 and criterion 11 from templates synthesized with and without an Alarm_Email and SHALL verify criterion 5 with invalid values.

### Requirement 3: Least-privilege checks across all template policies

**User Story:** As a reviewer, I want wildcard checks to cover every identity and resource policy in the template, so that new infrastructure cannot widen access unnoticed.

#### Acceptance Criteria

1. THE Infra_Test_Suite SHALL inspect every Template_Policy_Statement in templates synthesized with and without an Alarm_Email.
2. IF a Template_Policy_Statement has `Resource` equal to `*` or a `Resource` list containing `*`, THEN THE Infra_Test_Suite SHALL fail with a message naming the logical ID and statement.
3. IF an `Allow` Template_Policy_Statement in an S3, SQS, or SNS resource policy has principal `*` or `{"AWS": "*"}`, THEN THE Infra_Test_Suite SHALL fail with a message naming the logical ID and statement.
4. THE Infra_Test_Suite SHALL assert that each synthesized template contains at least one `AWS::IAM::Policy` resource.

### Requirement 4: Benchmark runs write atomic, allowlisted reports

**User Story:** As the project author, I want the load test to write a report from a real AWS run, so that every performance claim traces to a measurement.

#### Acceptance Criteria

1. WHERE a report path is supplied, THE Load_Test_Script SHALL write the Benchmark_Report only after all requested stages and checks finish successfully.
2. WHERE a report path is supplied, THE Load_Test_Script SHALL record the SDK client region and the live open shard count in Run_Metadata.
3. WHERE a report path is supplied, THE Load_Test_Script SHALL record a UTC ISO 8601 start time ending in `Z`, target rates, stage duration, simulated user count, worker count, and an API sample count that is null when no API URL is supplied.
4. WHERE an Environment_Note is supplied, THE Load_Test_Script SHALL record the Environment_Note in Run_Metadata.
5. WHERE DLQ verification and ramp stages are requested together, THE Load_Test_Script SHALL complete DLQ verification before the first ramp stage and record both result types in one Run_Result.
6. THE Load_Test_Script SHALL restrict Run_Result to fields defined for Run_Metadata, Stage_Result, and DLQ_Check_Result.
7. IF execution raises an exception before report replacement, THEN THE Load_Test_Script SHALL leave any existing report path unchanged and exit non-zero.
8. WHEN the Load_Test_Script runs without a report path, THE Load_Test_Script SHALL preserve the existing per-stage JSON and DLQ-verification JSON console shapes.
9. IF a target rate is not a positive integer or stage duration is less than one second, THEN THE Load_Test_Script SHALL exit with a usage error before sending a record.

### Requirement 5: Canonical benchmark report rendering

**User Story:** As a reviewer, I want the report to state what was measured and how, so that benchmark figures can be interpreted and reproduced.

#### Acceptance Criteria

1. THE Report_Renderer SHALL compute Benchmark_Report text only from the Run_Result argument without filesystem, network, environment, or clock access.
2. WHEN the Report_Renderer receives equal Run_Results, THE Report_Renderer SHALL return identical text.
3. THE Report_Renderer SHALL render every Run_Metadata field in a metadata section.
4. THE Report_Renderer SHALL render one stage table row per Stage_Result in Run_Result order and one column per Stage_Result field.
5. IF a Stage_Result measurement is absent, null, NaN, or infinite, THEN THE Report_Renderer SHALL render the corresponding table cell as `n/a`.
6. THE Report_Renderer SHALL preserve the recorded digit representation of each finite measurement without additional rounding.
7. THE Report_Renderer SHALL render a methodology section defining every Stage_Result field and unit.
8. THE Report_Renderer SHALL state that server inference latency covers the DynamoDB query, feature merge, and scoring inside the Prediction_API; client latency adds the load-generator network path; API probes are sequential after each stage; PutRecords latency is measured per call of at most 500 records; and whole-second event timestamps can overstate freshness by at most 999 milliseconds.
9. WHERE Run_Result contains a DLQ_Check_Result, THE Report_Renderer SHALL render valid events sent, events counted, Poison_Pill discovery, and the pass or fail outcome.
10. THE Report_Renderer SHALL embed the complete Run_Result in one fenced JSON block and SHALL encode NaN and infinite measurements as null.
11. WHEN the Report_Extractor parses Report_Renderer output containing only finite measurements or null, THE Report_Extractor SHALL return a Run_Result equal to the rendered Run_Result.
12. WHEN an Environment_Note contains pipes, backticks, heading characters, line breaks, or Unicode, THE Report_Renderer SHALL preserve the Environment_Note without changing report heading, table-row, or code-fence structure.
13. IF a Run_Result contains no Stage_Result and no DLQ_Check_Result, THEN THE Report_Renderer SHALL raise ValueError.

### Requirement 6: Report integrity and documented latency figures

**User Story:** As the project author, I want automated checks tying latency claims to the generated report, so that unmeasured or hand-edited figures cannot enter public documentation.

#### Acceptance Criteria

1. WHILE `RESULTS.md` exists, IF re-rendering the extracted Run_Result differs from `RESULTS.md` after CRLF-to-LF normalization, THEN THE Docs_Consistency_Tests SHALL fail.
2. WHILE `RESULTS.md` exists, IF a Latency_Claim differs from every finite millisecond measurement in the embedded Run_Result, THEN THE Docs_Consistency_Tests SHALL fail with the file, one-based line number, and value.
3. WHILE `RESULTS.md` does not exist, IF the README or a Notes_Docs file contains a Latency_Claim, THEN THE Docs_Consistency_Tests SHALL fail with the file, one-based line number, and value.
4. IF a README or Notes_Docs line contains a Latency_Claim without a same-line link to `RESULTS.md`, THEN THE Docs_Consistency_Tests SHALL fail.
5. THE Docs_Consistency_Tests SHALL run offline in the normal CI test suite.

### Requirement 7: Authorized AWS benchmark and teardown runbook

**User Story:** As the project author, I want one ordered AWS runbook, so that deployment, measurement, evidence review, and teardown happen in one authorized session.

#### Acceptance Criteria

1. THE README SHALL document setup in this order: deploy the Pipeline_Stack with an optional Alarm_Email, confirm the SNS subscription, record stack outputs, and upload the Bundled_Model to the Model_Bucket.
2. THE README SHALL document measurement in this order: start the AWS-mode API in the DynamoDB region, run the Load_Test_Script with DLQ verification, an Environment_Note, and `--report RESULTS.md`, review the Benchmark_Report, update only exact linked Latency_Claims, and commit the report with matching documentation.
3. THE README SHALL document teardown in this order: stop the API host, run `cdk destroy`, and confirm through CloudFormation that the stack no longer exists.
4. THE README SHALL provide an `aws cloudwatch set-alarm-state` command that sends a test notification through the Alarm_Topic.
5. THE README SHALL list billable resources and SHALL explain how to find and delete confirmed CloudWatch Logs groups left after stack deletion.
6. THE README SHALL state that only the Load_Test_Script writes `RESULTS.md` and that manual report edits fail Docs_Consistency_Tests.
7. THE README SHALL state that AWS CLI, CDK CLI, credentials, notification-email control, and cost approval are prerequisites for the manual runbook rather than automated test prerequisites.

### Requirement 8: Bundled model and metadata match the default training run

**User Story:** As a reviewer, I want the bundled JSON model and reported metrics to match one deterministic training command, so that model quality and serving assumptions are reproducible.

#### Acceptance Criteria

1. THE Bundled_Model SHALL contain coefficients and intercept matching the Default_Training_Run within absolute tolerance 0.001 and means and scales within absolute tolerance 0.000001, excluding only the model-version value.
2. THE Training_Script SHALL write Artifact_Metadata with schema version 1, feature lookback 5, label horizon 600 seconds, a synthetic-data marker, seed 7, Default_Training_Config, a non-empty model version, and test metrics.
3. THE Artifact_Metadata test metrics SHALL contain train sample count, test sample count, and test AUC from the same Default_Training_Run that produced the model parameters.
4. THE README SHALL state the Default_Training_Run train sample count, test sample count, and test AUC and SHALL identify synthetic data and a time-based split.
5. IF a Bundled_Model parameter differs beyond criterion 1 tolerances, THEN THE Training_Consistency_Test SHALL fail.
6. IF Artifact_Metadata or README figures differ from the Default_Training_Run beyond an AUC tolerance of 0.001 or exact sample-count equality, THEN THE Training_Consistency_Test SHALL fail.
7. THE Training_Consistency_Test SHALL run offline and complete within 60 seconds on the CI runner.
8. THE Training_Script SHALL write only JSON accepted by `LogisticModel.from_dict` and `LogisticModel.from_json`.

### Requirement 9: Accurate public wording, guarantees, and limitations

**User Story:** As a Kiroween judge, I want public wording to match demonstrated behavior, so that the project does not overstate model meaning, deployment durability, scalability, security, or operational maturity.

#### Acceptance Criteria

1. THE README SHALL state the exact count reported by `pytest --collect-only -q` at the documentation-update commit and SHALL list property-based tests among the test categories.
2. THE README SHALL describe wildcard checks as covering every Template_Policy_Statement and SHALL state that the AWS-managed `AWSLambdaBasicExecutionRole` allows CloudWatch Logs actions on wildcard resources.
3. THE README SHALL state that the Teardown_Function empties the versioned Model_Bucket during `cdk destroy`.
4. THE README SHALL describe the Alarm_Topic, `alarm_email` context key, TLS-only topic policy, and subscription confirmation.
5. THE README SHALL list bad base64, invalid UTF-8, malformed JSON, parser over-nesting, schema rejection, timestamps above MAX_TIMESTAMP, and timestamps beyond Allowed_Future_Skew as Poison_Pill categories.
6. THE README SHALL state that DLQ delivery is at-least-once and that the sequence number is the inspection-time deduplication key.
7. THE Notes_Docs SHALL carry criteria 2 through 6 corrections wherever the Notes_Docs discuss the same behavior.
8. THE Notes_Docs file `notes/README_CN.md` SHALL reference `notes/GUIDE_ELI13_EN_CN.md` at the actual path.
9. THE Public_Documentation SHALL identify the product as a `Real-Time Feature Engineering & Online Inference Pipeline` and the serving store as a `lightweight DynamoDB-backed online feature store`.
10. IF Public_Documentation describes the product, excluding the literal Repository name, as ELT, production-grade, or a full feature store, THEN THE Docs_Consistency_Tests SHALL fail with the file and line.
11. THE Public_Documentation SHALL state the limitations of synthetic data, an uncalibrated Conversion_Score, an approximate minute-bucket window, ephemeral Render state, single-shard idempotency without reshard support, and separately hosted AWS-mode API execution.
12. THE Public_Documentation SHALL describe the DLQ as retaining Payload_Preview and Payload_Digest rather than a complete raw payload.
13. THE Public_Documentation SHALL state the DLQ retention period of 14 days and SHALL limit public-demo examples to fake data.
14. THE Public_Documentation SHALL state that DynamoDB TTL is asynchronous cleanup rather than a query-correctness boundary.
15. THE Public_Documentation SHALL state that the Conversion_Score represents relative first-purchase propensity over the next ten minutes on synthetic data.
16. IF Public_Documentation or Dashboard labels the Conversion_Score as a probability, THEN THE Docs_Consistency_Tests SHALL fail with the file and location.
17. THE Repository SHALL track every file in the Public_Spec_Set before the final submission commit.

### Requirement 10: Property-based test infrastructure

**User Story:** As a maintainer, I want reproducible generated tests that run offline, so that invariants are checked over more inputs than a small example suite can cover.

#### Acceptance Criteria

1. THE Repository SHALL declare `hypothesis` in `requirements-dev.txt` and in the `dev` extra of `pyproject.toml`.
2. THE Property_Test_Suite SHALL include properties for Requirements 11 through 17 and criteria 5.11 and 5.12.
3. THE Property_Test_Suite SHALL run without AWS credentials, service endpoints, or network access and SHALL use in-memory DynamoDB and SQS fakes.
4. THE Property_Test_Suite SHALL use a fake DynamoDB table that rejects every numeric value rejected by the boto3 DynamoDB serializer.
5. THE Property_Test_Suite SHALL use a fake SQS queue that rejects bodies over 262,144 UTF-8 bytes and characters outside SQS_Allowed_Characters.
6. WHILE `CI` equals `true`, THE Property_Test_Suite SHALL generate examples deterministically.
7. WHILE `CI` equals `true`, THE Property_Test_Suite SHALL run at least 100 examples per property with no per-example deadline.
8. THE Property_Test_Suite SHALL complete within 60 seconds on the CI runner.
9. THE Property_Test_Suite SHALL name the validated acceptance criteria in each property test docstring.
10. THE Repository SHALL list `.hypothesis/` in `.gitignore`.
11. IF the Property_Test_Suite fails or cannot collect on Python 3.11 or Python 3.12, THEN THE CI SHALL produce a failing required test result.
12. WHEN a test exercises time-dependent stream, local-backend, or rate-limit behavior, THE Property_Test_Suite SHALL use an injected Process_Clock without sleeping.

### Requirement 11: Shared event and user ID validation contract

**User Story:** As a pipeline developer, I want one exact event and user ID contract, so that every ingested user can be queried and every rejection uses a predictable exception type.

#### Acceptance Criteria

1. IF the Event_Validator rejects a value that `json.loads` can return, THEN THE Event_Validator SHALL raise ValueError and no other exception type.
2. IF `event_type` is a JSON array or JSON object, THEN THE Event_Validator SHALL raise ValueError.
3. IF `timestamp` is a Boolean, is not an integer, is less than 1, or exceeds MAX_TIMESTAMP, THEN THE Event_Validator SHALL raise ValueError.
4. IF `user_id` does not match USER_ID_PATTERN, THEN THE Event_Validator SHALL raise ValueError.
5. WHEN the Event_Validator accepts a value, THE Event_Validator SHALL return exactly `user_id`, `event_type`, and `timestamp` with input-equivalent values.
6. WHEN the Event_Validator receives a previously returned Valid_Event, THE Event_Validator SHALL return an equal Valid_Event.
7. WHEN the Training_Script reads a line that fails JSON parsing, parser recursion, or Event_Validator validation, THE Training_Script SHALL skip the rejected line and continue in source order.
8. IF a Prediction_API user ID does not match USER_ID_PATTERN, THEN THE Prediction_API SHALL return HTTP 422 before a DynamoDB or Local_Backend query.
9. THE Event_Validator and Prediction_API SHALL use one shared USER_ID_PATTERN definition and one shared 128-character maximum.

### Requirement 12: Bucket aggregation invariants

**User Story:** As a pipeline developer, I want in-memory aggregation to conserve events and remain independent of irrelevant arrival ordering, so that batching does not alter stored features.

#### Acceptance Criteria

1. WHEN the Bucket_Aggregator aggregates `(sequence number, Valid_Event)` pairs, THE Bucket_Aggregator SHALL produce `total_events` values summing to the input length.
2. WHEN the Bucket_Aggregator aggregates input pairs, THE Bucket_Aggregator SHALL make `view_count + click_count + purchase_count` equal `total_events` in every Bucket.
3. WHEN the Bucket_Aggregator aggregates input pairs, THE Bucket_Aggregator SHALL place each pair under `(user_id, timestamp // 60)` and list each sequence number exactly once in input order.
4. WHEN the Bucket_Aggregator aggregates input pairs, THE Bucket_Aggregator SHALL set each `last_event_ts` to the maximum event timestamp in the Bucket.
5. WHEN the input list is reordered, THE Bucket_Aggregator SHALL preserve Bucket keys, counters, maximum timestamps, and sequence-number sets.
6. WHEN one event has the unique maximum timestamp in a Bucket, THE Bucket_Aggregator SHALL select that event's type for every input order.
7. WHEN multiple events share a Bucket maximum timestamp, THE Bucket_Aggregator SHALL select the event type from the last tied event in input order.

### Requirement 13: Replay idempotency within one unchanged shard

**User Story:** As a pipeline operator, I want retries on the supported single shard to converge to exactly-once bucket state, so that partial failures do not inflate features.

#### Acceptance Criteria

1. WHEN one-shard records are delivered in batches of 1 through 100 under Kinesis_Redelivery with finitely many transient DynamoDB failures, THE Stream_Consumer SHALL leave every counter equal to counts over distinct Valid_Events.
2. WHEN delivery in criterion 1 completes, THE Stream_Consumer SHALL leave each `last_event_ts` equal to the maximum timestamp among distinct Valid_Events in the Bucket.
3. WHEN delivery in criterion 1 completes, THE Stream_Consumer SHALL leave each `last_event_type` equal to Bucket_Aggregator output for sequence-number order.
4. WHEN the same successful batch is delivered twice without failures, THE Stream_Consumer SHALL leave every DynamoDB item unchanged after the second delivery.
5. WHEN a Bucket write fails, THE Stream_Consumer SHALL report every current-batch sequence number for the failed Bucket and no sequence number for a successful Bucket.
6. WHEN the Stream_Consumer returns failures, THE Stream_Consumer SHALL list only current-batch sequence numbers, each at most once, in batch order.
7. THE Pipeline_Stack SHALL synthesize exactly one provisioned Kinesis shard.
8. IF `shard_count` differs from 1, THEN THE Pipeline_Stack SHALL fail synthesis with an error describing the single-shard idempotency constraint.
9. THE Public_Documentation SHALL state that Kinesis sequence numbers are shard-scoped and that changing `shard_count` alone does not preserve the idempotency guarantee.
10. THE Public_Documentation SHALL identify shard-aware watermarks or producer event IDs as prerequisites for future reshard-safe idempotency.

### Requirement 14: Event-time checks and poison-pill isolation

**User Story:** As a pipeline operator, I want malformed and implausibly future records isolated with bounded diagnostics, so that one bad record cannot stall a shard, expose a large payload, or corrupt serving-time windows.

#### Acceptance Criteria

1. IF a Valid_Event timestamp exceeds Processing_Time plus Allowed_Future_Skew, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill.
2. WHEN the Stream_Consumer evaluates ingress event time, THE Stream_Consumer SHALL obtain Processing_Time from an injectable Process_Clock.
3. IF a record contains a Millisecond_Timestamp, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill with a sanitized epoch-seconds reason.
4. WHEN a batch mixes Poison_Pills and Valid_Events and all writes and sends succeed, THE Stream_Consumer SHALL return an empty failure list.
5. WHEN a batch is processed as in criterion 4, THE Stream_Consumer SHALL count every Valid_Event exactly once.
6. WHEN a batch is processed as in criterion 4, THE Stream_Consumer SHALL send exactly one DLQ_Envelope per Poison_Pill.
7. WHEN a Poison_Pill payload decodes as UTF-8, THE DLQ_Envelope SHALL contain a Payload_Preview equal to the complete text or a text prefix.
8. IF strict base64 or UTF-8 decoding fails, THEN THE DLQ_Envelope SHALL contain a `<base64:...>` Payload_Preview equal to the complete fallback or a fallback prefix.
9. IF JSON nesting exceeds the parser recursion limit, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill.
10. IF a record timestamp exceeds MAX_TIMESTAMP, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill.
11. THE DLQ_Envelope SHALL contain the Poison_Pill sequence number, partition key, sanitized reason, Payload_Preview, Payload_Digest, truncation flag, source ARN when available, and receive time.
12. THE DLQ_Envelope SHALL limit Payload_Preview to at most 4,096 Unicode code points.
13. THE DLQ_Envelope SHALL set the truncation flag exactly when Payload_Preview omits a suffix of the diagnostic source representation.
14. THE DLQ_Envelope SHALL contain the Payload_Digest computed from the complete Payload_Digest_Input rather than Payload_Preview.
15. THE Stream_Consumer SHALL limit each serialized DLQ_Envelope to 262,144 UTF-8 bytes.
16. THE Stream_Consumer SHALL serialize each DLQ_Envelope using only SQS_Allowed_Characters.
17. IF a DLQ send fails, THEN THE Stream_Consumer SHALL report the Poison_Pill sequence number in the failure list.
18. WHEN Kinesis_Redelivery delivers one Poison_Pill more than once, THE Stream_Consumer SHALL send one DLQ_Envelope per successful delivery with the same sequence number and Payload_Digest.
19. WHEN the Dashboard displays a Payload_Preview or sanitized reason, THE Dashboard SHALL HTML-escape the complete displayed value.
20. IF a DLQ_Envelope contains a `raw_payload` field or a complete payload exceeding the Payload_Preview limit, THEN THE Property_Test_Suite SHALL fail.
21. THE Demo_API, Load_Test_Script, and Training_Script SHALL emit event timestamps as positive integer epoch seconds.

### Requirement 15: Fixed approximate window and bounded queries

**User Story:** As an ML engineer, I want serving queries and feature aggregation to use the model's fixed bounded window, so that future buckets and unsupported lookbacks cannot influence scoring.

#### Acceptance Criteria

1. WHEN Query_Boundary is computed for Query_Time, THE Query_Boundary SHALL return `(Query_Time − 300) // 60` as the lower minute and `Query_Time // 60` as the upper minute.
2. WHEN the Prediction_API queries DynamoDB, THE Prediction_API SHALL include both Query_Boundary values in the sort-key condition.
3. WHEN the Prediction_API queries one user, THE Prediction_API SHALL retrieve at most the six minute keys from the inclusive Query_Boundary range.
4. IF a stored Bucket is a Future_Bucket, THEN THE Prediction_API SHALL exclude the Future_Bucket from query results.
5. WHEN the Feature_Builder merges Buckets, THE Feature_Builder SHALL sum counters only from Active_Buckets.
6. WHEN the Feature_Builder merges Active_Buckets, THE Feature_Builder SHALL set `active_buckets` to the number of Active_Buckets.
7. WHEN the Feature_Builder merges Active_Buckets, THE Feature_Builder SHALL compute CTR as clicks divided by `max(views, 1)` and events per minute as total events divided by 5.
8. WHILE at least one Active_Bucket exists, THE Feature_Builder SHALL return recency greater than or equal to 0 and less than 360 seconds and freshness that is null or non-negative.
9. WHILE no Active_Bucket exists, THE Feature_Builder SHALL return zero counter features and null recency, last-event timestamp, and freshness.
10. WHEN Active_Buckets have distinct minute keys, THE Feature_Builder SHALL return order-independent counter, score-input, and last-event features.
11. WHEN `to_model_input` converts fixed-window features, THE Feature_Builder SHALL return exactly `len(MODEL_FEATURES)` finite floats with the model-input recency clamped to 0 through 300 seconds.
12. WHEN the oldest Active_Bucket contains events before the exact `Query_Time − 300` cutoff, THE Feature_Builder SHALL include no event more than 59 seconds older than the exact cutoff.
13. THE Property_Test_Suite SHALL execute a generated or boundary-example test proving criterion 12 for every second offset within a minute.
14. THE Public_Documentation and Window_Metadata SHALL call the feature window a `minute-bucketed approximate 5-minute window` and SHALL disclose the 59-second maximum overcount.
15. THE Public_Documentation SHALL state that application query bounds and Feature_Builder filtering provide correctness while the one-hour Bucket TTL provides cleanup.
16. WHEN a Late_Event falls within the inclusive Query_Boundary minute range, THE Stream_Consumer SHALL count the Late_Event in the event-time Bucket.
17. WHEN a Late_Event falls below the lower Query_Boundary minute, THE Prediction_API SHALL exclude the Late_Event from serving features.
18. WHEN an out-of-order event is accepted, THE Stream_Consumer SHALL increment the event-time Bucket counters and SHALL preserve the maximum event timestamp as `last_event_ts`.
19. WHEN an accepted future-skew event belongs to a Future_Bucket, THE Prediction_API SHALL exclude the event until the corresponding bucket minute becomes current.
20. WHEN an accepted future-skew event shares the current minute, THE Public_Documentation SHALL describe the event as subject to minute-bucket approximation.
21. WHEN the Stream_Consumer writes a Bucket, THE Stream_Consumer SHALL set `expires_at` to `window_min × 60 + 3,600`.
22. THE Pipeline_Stack SHALL configure DynamoDB TTL on the `expires_at` attribute.

### Requirement 16: Full-width sequence-number ordering and migration boundary

**User Story:** As a pipeline developer, I want every documented Kinesis sequence-number width to sort numerically after padding, so that replay watermarks remain correct within the supported single shard.

#### Acceptance Criteria

1. THE Sequence_Padder SHALL set SEQ_WIDTH to 129.
2. WHEN the Sequence_Padder pads two decimal sequence numbers of 1 through 129 digits, THE Sequence_Padder SHALL produce lexicographic order equal to numeric order.
3. WHEN the Sequence_Padder pads a decimal sequence number of 1 through 129 digits, THE Sequence_Padder SHALL return exactly 129 digits with the same integer value.
4. IF a sequence number is empty, non-decimal, or longer than 129 digits, THEN THE Sequence_Padder SHALL raise ValueError.
5. THE Property_Test_Suite SHALL generate and test one-through-129-digit sequence numbers, including the 129-digit boundary.
6. THE README SHALL require deletion and recreation of any existing feature table before deployment of the 129-character watermark format.
7. THE README SHALL state that the feature provides no mixed-width migration and no in-place watermark conversion.

### Requirement 17: Bounded model scoring and JSON artifact round trips

**User Story:** As an ML engineer, I want numerical scoring and artifact serialization to fail explicitly on invalid values, so that the API cannot emit an invalid Conversion_Score or silently alter a model.

#### Acceptance Criteria

1. WHEN the Model_Scorer scores a vector of `len(MODEL_FEATURES)` finite values and Linear_Score is not NaN, THE Model_Scorer SHALL return a Conversion_Score `s` with `0.0 ≤ s ≤ 1.0`.
2. IF Linear_Score is NaN, THEN THE Model_Scorer SHALL raise ValueError.
3. IF a model input contains NaN or infinity, THEN THE Model_Scorer SHALL raise ValueError.
4. IF Model_Artifact parameters or required Artifact_Metadata are absent, malformed, or non-finite, THEN THE Model_Scorer SHALL raise ValueError during loading.
5. WHEN a Model_Artifact accepted by `from_dict` is converted by `to_dict`, serialized with `json.dumps`, and loaded by `from_json`, THE Model_Scorer SHALL produce a model equal to the original model, including Artifact_Metadata.
6. THE Model_Scorer SHALL preserve stable saturation to 0.0 or 1.0 when finite model inputs produce an infinite Linear_Score through arithmetic overflow.

### Requirement 18: Fixed five-minute API and honest conversion-score contract

**User Story:** As a demo user, I want the API and dashboard to match the trained model's fixed assumptions, so that unsupported windows and probability claims do not misrepresent the output.

#### Acceptance Criteria

1. WHEN `lookback_minutes` is omitted, THE Prediction_API SHALL use Fixed_Lookback.
2. WHEN `lookback_minutes=5` is supplied, THE Prediction_API SHALL use Fixed_Lookback.
3. IF `lookback_minutes` has any value other than integer 5, THEN THE Prediction_API SHALL return HTTP 422 before querying DynamoDB or the Local_Backend.
4. THE Dashboard SHALL present Fixed_Lookback without an alternate-window selector.
5. THE Prediction_API SHALL return the public field `conversion_score` and Window_Metadata.
6. IF a Prediction_API response contains `purchase_probability`, THEN THE API_Test_Suite SHALL fail.
7. THE Dashboard SHALL label `conversion_score` as a first-purchase conversion score rather than a probability.
8. THE Public_Documentation SHALL state that balanced class weights and absent calibration make Conversion_Score a relative score rather than an estimated real-world probability.
9. WHEN the API loads a Model_Artifact, THE API SHALL require schema version 1, feature lookback 5, label horizon 600 seconds, and feature names equal to MODEL_FEATURES.
10. IF Artifact_Metadata disagrees with serving constants, THEN THE API SHALL fail startup before accepting requests and SHALL log a sanitized configuration error.
11. THE API_Test_Suite SHALL verify criteria 1 through 10 without AWS credentials.

### Requirement 19: Render Free Blueprint and portable container startup

**User Story:** As the project author, I want one reproducible Render Free deployment definition, so that judges can use the public demo and a later plan upgrade requires no code change.

#### Acceptance Criteria

1. THE Repository SHALL contain a root `render.yaml` Render_Blueprint.
2. THE Render_Blueprint SHALL declare exactly one Docker Render_Web_Service on Render_Free_Plan using the root Dockerfile.
3. THE Render_Blueprint SHALL set the health-check path to `/health/ready`.
4. THE Render_Blueprint SHALL configure Local_Mode and deterministic startup seeding through explicit non-secret environment values.
5. THE Render_Blueprint SHALL contain no secret value, account identifier, generated Render URL, personal email address, persistent disk, database, or additional service.
6. WHEN an operator upgrades the Render_Web_Service from Render_Free_Plan to an always-on plan, THE Render_Web_Service SHALL require only a plan-setting change and no application-code change.
7. WHEN `PORT` is present, THE Container_Runtime SHALL bind `0.0.0.0` on Render_Assigned_Port.
8. WHEN `PORT` is absent, THE Container_Runtime SHALL bind `0.0.0.0` on port 8000.
9. THE Container_Runtime SHALL execute the API as a non-root operating-system user.
10. THE Offline_Test_Suite SHALL parse the Render_Blueprint and container command and SHALL verify criteria 2 through 5 and 7 through 9.

### Requirement 20: Public routing, liveness, readiness, and safe errors

**User Story:** As a demo visitor and operator, I want distinct routing and health semantics with safe failures, so that Render and users can distinguish a live process from a ready backend without seeing sensitive internals.

#### Acceptance Criteria

1. WHEN a client requests `GET /`, THE Health_API SHALL return an HTTP 307 redirect with `Location: /dashboard`.
2. WHEN the API process can serve requests, THE Health_API SHALL return HTTP 200 from `GET /health/live` without calling a model backend or data backend.
3. WHILE Local_Mode is active, THE Health_API SHALL return HTTP 200 from `GET /health/ready` only when the model passes Artifact_Metadata validation and a non-mutating Local_Backend readiness check succeeds.
4. WHILE AWS_Mode is active, THE Health_API SHALL return HTTP 200 from `GET /health/ready` only when the model passes Artifact_Metadata validation and AWS_Readiness_Probe succeeds.
5. WHEN a client requests `GET /health`, THE Health_API SHALL return the same status and public readiness fields as `GET /health/ready`.
6. IF readiness validation fails, THEN THE Health_API SHALL return HTTP 503 with Public_Error code `service_not_ready` and a stable generic message.
7. IF the Prediction_API cannot query the AWS feature store, THEN THE Prediction_API SHALL return HTTP 503 with Public_Error code `feature_store_unavailable` and a stable generic message.
8. WHEN an AWS readiness or prediction call fails, THE API SHALL log exception details server-side with structured context.
9. IF a health or 503 response contains raw SDK exception text, credentials, table names, ARNs, endpoint URLs, or stack traces, THEN THE API_Test_Suite SHALL fail.
10. THE API_Test_Suite SHALL verify root, dashboard, liveness, Local_Mode readiness, AWS_Mode readiness, compatibility health, and failure responses with offline fakes.

### Requirement 21: Visible, deterministic, and bounded public demo state

**User Story:** As the operator of a free public demo, I want ephemeral state and mutation traffic bounded, so that cold starts are understandable and one visitor cannot exhaust process memory.

#### Acceptance Criteria

1. THE Public_Demo SHALL keep Local_Demo_State only in process memory.
2. WHEN Local_Mode starts with seeding enabled, THE Demo_API SHALL establish exactly one Seed_State.
3. WHEN startup seeding is invoked more than once in one process, THE Demo_API SHALL leave Seed_State unchanged after the first successful invocation.
4. THE Dashboard SHALL display a visible notice that Render Free can sleep and that cold starts, redeploys, or process restarts reset demo state.
5. WHILE Local_Mode is active, THE Demo_API SHALL expose `POST /demo/reset`.
6. WHEN `POST /demo/reset` succeeds, THE Demo_API SHALL clear Local_Demo_State and restore exactly one Seed_State using Process_Clock.
7. WHILE AWS_Mode is active, THE Demo_API SHALL return HTTP 404 for `POST /demo/reset`.
8. WHILE AWS_Mode is active, THE Demo_API SHALL return HTTP 404 for other Demo_Mutation_Endpoints unless `ENABLE_DEMO_ENDPOINTS=true` and required stream configuration is present.
9. WHEN a Local_Backend operation observes a Bucket with `expires_at <= Process_Clock`, THE Local_Backend SHALL physically remove the expired Bucket from memory.
10. THE Local_Backend SHALL retain at most Local_Bucket_Limit Buckets, Local_Archive_Limit archive entries, and Local_DLQ_Limit DLQ messages.
11. WHEN an unexpired Bucket insertion would exceed Local_Bucket_Limit, THE Local_Backend SHALL evict the Bucket with the earliest expiration and deterministic key tie-breaker before retaining the new Bucket.
12. IF a burst count is outside 1 through Demo_Burst_Limit, THEN THE Demo_API SHALL return HTTP 422 before mutating Local_Demo_State.
13. THE Demo_Rate_Limiter SHALL apply one shared configurable request budget to every Demo_Mutation_Endpoint.
14. IF a Demo_Mutation_Endpoint exceeds the current Demo_Rate_Limiter budget, THEN THE Demo_API SHALL return HTTP 429 with an integer `Retry-After` header and SHALL leave Local_Demo_State unchanged.
15. WHILE the Demo_Rate_Limiter blocks mutations, THE Demo_Read_Endpoints SHALL remain available.
16. WHEN tests exercise expiration, capacity eviction, reset, seeding, or rate limiting, THE Offline_Test_Suite SHALL inject Process_Clock and SHALL use no sleep.
17. IF a configured local capacity, rate-limit request count, or rate-limit window is not a positive integer, THEN THE Demo_API SHALL fail startup with a sanitized configuration error.

### Requirement 22: Manual Render deployment and public-link acceptance

**User Story:** As the project author, I want an authorized Render acceptance checklist, so that the broken Vercel link is replaced only after the new deployment has been verified.

#### Acceptance Criteria

1. THE Render_Runbook SHALL document GitHub connection, Blueprint creation, Render_Free_Plan selection, and deployment without requiring a secret environment value.
2. THE Render_Runbook SHALL document waiting through a cold start before evaluating readiness.
3. THE Render_Runbook SHALL verify root redirect, dashboard rendering, liveness, readiness, fixed-window prediction, reset, deterministic reseeding, mutation rate limiting, and readable prediction during rate limiting.
4. THE Render_Runbook SHALL update the GitHub Homepage and Devpost Try It Out URL only after the generated Render URL passes criterion 3.
5. THE Render_Runbook SHALL state that Render account connection, URL creation, GitHub metadata changes, and Devpost changes require explicit user authorization and manual execution.
6. THE Render_Runbook SHALL explain Render Free sleep and ephemeral resets and SHALL identify Render Always-On as a later plan-only upgrade.
7. THE Render_Runbook SHALL state that the Public_Demo contains fake data and no persistent Render data service.
8. IF Public_Documentation references Vercel as the active deployment target, THEN THE Docs_Consistency_Tests SHALL fail with the file and line.
9. WHILE no generated Render URL has passed manual acceptance, THE Repository SHALL contain no account-specific Render URL.
10. WHERE a generated Render URL has passed manual acceptance, THE Public_Documentation SHALL identify the URL as the ephemeral Local_Mode demo rather than the AWS deployment.

### Requirement 23: Dependency stability and CI quality gates

**User Story:** As a maintainer, I want portable dependency controls and lightweight quality gates, so that deadline changes do not silently break supported Python versions or lower code quality.

#### Acceptance Criteria

1. THE Repository SHALL commit Dependency_Constraints with compatible lower and upper bounds for runtime, development, training, infrastructure, lint, coverage, and audit dependencies.
2. THE Dependency_Constraints SHALL contain no platform-specific hash requirement and SHALL support Python 3.11 and Python 3.12.
3. THE Repository SHALL apply Dependency_Constraints consistently to local requirements installation, Docker installation, and CI installation.
4. THE Offline_Test_Suite SHALL verify that direct dependencies in `requirements.txt`, `requirements-dev.txt`, and `pyproject.toml` have consistent compatible ranges.
5. WHEN the API_Test_Suite uses FastAPI or Starlette TestClient, THE API_Test_Suite SHALL emit no TestClient deprecation warning.
6. THE CI SHALL run Ruff in check mode over First_Party_Python and tests.
7. THE CI SHALL measure line coverage over First_Party_Python and SHALL fail below 80 percent.
8. THE CI SHALL run a dependency vulnerability audit in a separate step from offline functional tests.
9. IF the dependency audit reports a known vulnerability, THEN THE CI SHALL fail with the affected package and advisory identifier.
10. THE CI SHALL run functional test jobs without advisory-service, AWS, or Render network calls.
11. WHEN CI runs for a push or pull request, THE CI SHALL build the root Docker image in one non-matrix build job without starting the container or a watcher.
12. THE CI SHALL run the complete offline test suite on both Python 3.11 and Python 3.12.
13. IF either supported Python job, Ruff, coverage, Docker build, dependency audit, or spec/repository check fails, THEN THE CI SHALL produce a failing overall result.
