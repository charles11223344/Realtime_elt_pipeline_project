# Requirements Document

## Introduction

This spec hardens the real-time clickstream pipeline in this repository (Kinesis → Lambda → DynamoDB one-minute buckets with an SQS DLQ → FastAPI inference, deployed with the AWS CDK in Python) before the Kiroween 2026 hackathon submission. The work covers five areas found in a repository review:

1. Stack teardown: `cdk destroy` fails once a model has been uploaded to the versioned model bucket (Requirement 1).
2. Alarm notifications: the three CloudWatch alarms have no actions (Requirement 2). Requirement 3 extends the least-privilege test to the policies that Requirements 1 and 2 add.
3. Measured benchmark results: the README claims "sub-50ms inference" without a report. This spec adds a generated `RESULTS.md`, tests that tie documented figures to it, and a runbook for the one manual AWS run (Requirements 4 to 7).
4. Documentation accuracy: the README's AUC range, test count, and some stated guarantees disagree with the code (Requirements 8 and 9).
5. Property-based tests with Hypothesis for validation, aggregation, replay, poison-pill isolation, sliding windows, sequence ordering, and model scoring (Requirements 10 to 17).

**Findings verified in this workspace**

- The default command `python scripts/train_model.py` (seed 7) prints 87,119 train samples, 21,786 test samples, and test AUC 0.7408. Its parameters differ from the bundled `models/model.json` (largest coefficient difference 0.068), so the bundled artifact predates the current code.
- Setting `auto_delete_objects=True` adds a `Custom::S3AutoDeleteObjects` resource, a provider role that carries only the AWS managed `AWSLambdaBasicExecutionRole` policy, and a bucket-policy statement scoped to the bucket and its objects. The current no-wildcard test reads only `AWS::IAM::Policy` resources, so the test would not inspect the new statement.
- `enforce_ssl=True` on an SNS topic produces a topic policy that holds only the TLS deny statement. That policy replaces the default SNS access policy, and CloudWatch alarms then fail with "not authorized to perform: SNS:Publish" unless the policy allows `cloudwatch.amazonaws.com` ([AWS re:Post Knowledge Center](https://repost.aws/knowledge-center/cloudwatch-receive-sns-for-alarm-trigger), [re:Post question about `enforce_ssl`](https://repost.aws/questions/QUbN7E8m94RFONwHvhwgQjhA/sns-access-policy)). The same Knowledge Center article confirms that CloudWatch cannot publish to a topic encrypted with `alias/aws/sns`.
- `validate_event` raises `TypeError`, not `ValueError`, when `event_type` is a JSON array or object. The Lambda handler catches `TypeError`, but `scripts/train_model.py --events` catches only `ValueError`.
- A record of 200,000 `[` characters (well under the 1 MiB Kinesis record limit) makes `json.loads` raise `RecursionError`, which `lambda_handler` does not catch. The whole invocation fails, the shard stalls while Lambda retries, and the payload never reaches the DLQ.
- `validate_event` accepts any positive integer timestamp. A 41-digit timestamp passes validation, boto3's DynamoDB serializer then raises `decimal.Inexact`, and `lambda_handler` fails the invocation. A millisecond timestamp is accepted and produces a bucket whose TTL falls around the year 55,840.
- The DLQ message keeps up to 200,000 characters of raw payload, but JSON escaping turns each non-ASCII character into 6 to 12 bytes. A 750 KB CJK payload produced a 1,200,225-byte message body, which exceeds the 1 MiB SQS message limit ([AWS What's New, August 2025](https://aws.amazon.com/about-aws/whats-new/2025/08/amazon-sqs-max-payload-size-1mib/)). The send fails and the record is retried instead of isolated.
- `notes/GUIDE_ELI13_EN_CN.md` repeats the unmeasured "under 50 milliseconds" claim. The README statement "No wildcard (`*`) IAM resources" omits that `AWSLambdaBasicExecutionRole` allows CloudWatch Logs actions on all resources.

**Decisions recorded in these requirements**

- In a combined run, DLQ verification runs before the ramp stages. All records share one shard, so DLQ verification records sent after the ramp would wait behind any backlog the ramp leaves (Requirement 4).
- `RESULTS.md` is public, so the Run_Result excludes the AWS account ID, the DLQ URL and the stream ARN (both contain the account ID), credentials, and the API URL (Requirement 4).
- Documented latency figures must equal measured values. Bound-style claims such as "sub-50ms" are replaced with figures from `RESULTS.md` (Requirement 6).
- The DLQ message limit is 262,144 bytes (256 KiB), the earlier SQS limit, so messages stay valid on queues configured with either the old or the new limit (Requirement 14).

**Constraints**

- `shared/features.py` stays the single source of truth for validation and feature logic.
- Model artifacts stay JSON. Pickle is never used.
- No policy statement in the synthesized template uses `Resource: "*"`.
- All tests run offline without AWS credentials on Python 3.11 and 3.12. The existing 65 tests keep passing; a test may be extended but not weakened.
- CDK code stays in Python.
- No benchmark number is typed by hand. `RESULTS.md` is created only by the user's manual AWS run, never by an implementation task and never as a placeholder.

**Out of scope (possible later additions)**

- Memory eviction for the local backend when the demo is hosted publicly.
- The GitHub repository "About" text, which should be updated after `RESULTS.md` exists, and the Devpost write-up.
- Restricting ingested `user_id` values to the API's path pattern `^[A-Za-z0-9_\-:.]+$`, so that ingest and serving accept the same IDs.
- Replacing `AWSLambdaBasicExecutionRole` with a policy scoped to the consumer's log group.
- A training-serving parity property that compares the features built by `scripts/train_model.py` with the serving path.
- Widening `SEQ_WIDTH`. The Kinesis API documents sequence numbers matching `0|([1-9]\d{0,128})`, which allows 129 digits ([Kinesis API reference](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_StartingPosition.html)), while `SEQ_WIDTH` is 128. Widening changes the stored `max_seq` format, so this spec keeps 128 and states the supported range in Requirement 16.

## Glossary

- **Pipeline_Stack**: The AWS CDK stack `RealtimePipelineStack` in `infra/pipeline_stack.py`, deployed as `RealtimeFeaturePipeline` by `infra/app.py`.
- **Model_Bucket**: The versioned S3 bucket `ModelArtifactsBucket` in the Pipeline_Stack that stores model artifacts.
- **Teardown_Function**: The function that empties the Model_Bucket during stack deletion, for example the custom resource that the CDK `auto_delete_objects` option creates.
- **Pipeline_Alarms**: The three CloudWatch alarms in the Pipeline_Stack: consumer Lambda errors, Kinesis iterator age, and DLQ visible messages.
- **Alarm_Topic**: The SNS standard topic in the Pipeline_Stack that the Pipeline_Alarms notify.
- **Alarm_Email**: An optional email address that the operator supplies at deploy time through the CDK context key `alarm_email`.
- **Template_Policy_Statement**: A statement in an `AWS::IAM::Policy`, `AWS::IAM::ManagedPolicy`, `AWS::S3::BucketPolicy`, `AWS::SQS::QueuePolicy`, or `AWS::SNS::TopicPolicy` resource, or in an inline `Policies` entry of an `AWS::IAM::Role`, in a template synthesized from the Pipeline_Stack.
- **Infra_Test_Suite**: The CDK template tests in `tests/test_infra.py`.
- **Load_Test_Script**: `scripts/load_test.py`.
- **Stage_Result**: The measurements of one load-test stage: target events per second, records sent, records accepted, records failed, records throttled, achieved events per second, PutRecords p50 and p99 latency, and, when the API is probed, client round-trip mean and p99 latency, server-side inference mean and p99 latency, and mean feature freshness. Latencies and freshness are in milliseconds.
- **DLQ_Check_Result**: The outcome of DLQ verification: valid events sent, events counted in DynamoDB, whether the Poison_Pill was found in the DLQ, and pass or fail.
- **Run_Metadata**: Run start time in UTC, AWS region, open shard count of the stream, target rates, stage duration in seconds, simulated user count, worker thread count, API probe sample count, and the optional Environment_Note.
- **Environment_Note**: Optional free text from the operator that describes where the load generator and the API ran, for example `EC2 in us-east-1, API on the same host`.
- **Run_Result**: The data of one benchmark run: one Run_Metadata, zero or more Stage_Results, and at most one DLQ_Check_Result.
- **Report_Renderer**: The pure function that converts a Run_Result into Benchmark_Report text.
- **Report_Extractor**: The function that parses the Run_Result embedded in Benchmark_Report text.
- **Benchmark_Report**: The Markdown document that the Report_Renderer produces, committed as `RESULTS.md` at the repository root.
- **README**: `README.md` at the repository root.
- **Notes_Docs**: The Markdown files under `notes/`.
- **Latency_Claim**: A number followed directly or after one space by `ms`, `milliseconds`, or `毫秒` in the README or a Notes_Docs file, for example "50ms", "18.2 ms", or "50 毫秒". Identifiers such as `inference_latency_ms` and `put_records_p50_ms` are not Latency_Claims.
- **Docs_Consistency_Tests**: Offline tests that compare `RESULTS.md` with the re-rendering of its embedded Run_Result and compare every Latency_Claim with the measurements in `RESULTS.md`.
- **Training_Script**: `scripts/train_model.py`.
- **Default_Training_Run**: Running the Training_Script with no arguments: 3,000 synthetic users over 7,200 seconds, seed 7, a 5-minute lookback, and a 0.8 train fraction.
- **Bundled_Model**: The committed model artifact `models/model.json`.
- **Training_Consistency_Test**: An offline test that runs the Default_Training_Run and compares its output with the Bundled_Model and the README training figures.
- **Model_Artifact**: A JSON logistic-regression artifact accepted by `LogisticModel.from_dict`.
- **Model_Scorer**: `LogisticModel` in `shared/model.py`.
- **Linear_Score**: The value `intercept + Σ coefficient × (x − mean) / scale` that the Model_Scorer passes to the sigmoid.
- **Event_Validator**: `validate_event` in `shared/features.py`.
- **Valid_Event**: A record payload that decodes to a JSON object accepted by the Event_Validator.
- **Poison_Pill**: A Kinesis record whose payload fails base64 decoding, UTF-8 decoding, JSON parsing, or the Event_Validator.
- **MAX_TIMESTAMP**: 253402300799, the Unix time of 9999-12-31T23:59:59Z.
- **Bucket**: The aggregate of Valid_Events for one `(user_id, window_min)` pair, where `window_min = timestamp // 60`.
- **Active_Bucket**: A Bucket whose `last_event_ts` is at least `now − 60 × L` for query time `now` and a lookback of L minutes.
- **Bucket_Aggregator**: `aggregate_batch_by_bucket` in `shared/features.py`.
- **Feature_Builder**: `build_sliding_window_features` and `to_model_input` in `shared/features.py`.
- **Query_Boundary**: `get_query_start_minute` in `shared/features.py`.
- **Stream_Consumer**: `lambda_handler` in `lambda_fn/lambda_function.py`, together with the DynamoDB and SQS clients that `lambda_handler` uses.
- **Sequence_Padder**: `pad_seq` in `lambda_fn/lambda_function.py`.
- **SEQ_WIDTH**: 128, the width to which the Sequence_Padder pads sequence numbers.
- **DLQ**: The SQS queue `PoisonPillDlq` that receives Poison_Pills and exhausted batches.
- **SQS_Allowed_Characters**: The Unicode characters that SQS accepts in a message body: U+0009, U+000A, U+000D, U+0020 to U+D7FF, U+E000 to U+FFFD, and U+10000 to U+10FFFF.
- **Kinesis_Redelivery**: How Lambda retries a Kinesis shard when the function reports batch item failures: the next delivery starts at the lowest sequence number in batchItemFailures and includes every later record of the shard, including records that already succeeded. Batch boundaries may differ between deliveries.
- **Property_Test_Suite**: The Hypothesis-based property tests that this spec adds under `tests/`.
- **CI**: The GitHub Actions workflow `.github/workflows/ci.yml`, which runs on Python 3.11 and 3.12.
- **Repository**: This Git repository, including `requirements-dev.txt`, `pyproject.toml`, and `.gitignore`.

## Requirements

### Requirement 1: Clean stack teardown after model uploads

**User Story:** As a developer who uploaded a model to the Model_Bucket, I want `cdk destroy` to delete the whole stack, so that a demo deployment leaves no billable resources behind.

#### Acceptance Criteria

1. WHEN the Pipeline_Stack is deleted, THE Pipeline_Stack SHALL delete every object version and every delete marker in the Model_Bucket before CloudFormation deletes the Model_Bucket.
2. THE Pipeline_Stack SHALL keep versioning, SSE-S3 encryption, blocking of all public access, and SSL enforcement enabled on the Model_Bucket.
3. THE Pipeline_Stack SHALL grant the permissions that empty the Model_Bucket only to the Teardown_Function role, and only on the Model_Bucket ARN and the Model_Bucket object ARNs.
4. THE Infra_Test_Suite SHALL assert from the synthesized template that the Teardown_Function empties the Model_Bucket on stack deletion and that the settings in criterion 2 remain enabled.

### Requirement 2: Alarm notifications through an SNS topic

**User Story:** As the operator of a deployed pipeline, I want alarm notifications sent to an email address that I choose at deploy time, so that I learn about consumer errors, stream lag, and DLQ messages without committing personal data.

#### Acceptance Criteria

1. THE Pipeline_Stack SHALL create exactly one Alarm_Topic.
2. THE Pipeline_Stack SHALL set the Alarm_Topic as the alarm action of each of the three Pipeline_Alarms.
3. WHERE an Alarm_Email is supplied, THE Pipeline_Stack SHALL create one email-protocol subscription of the Alarm_Email to the Alarm_Topic.
4. WHEN synthesis runs without an Alarm_Email, THE Pipeline_Stack SHALL create the Alarm_Topic and the alarm actions with zero subscriptions.
5. IF the supplied Alarm_Email contains whitespace, does not contain exactly one `@`, has an empty part before the `@`, or has no `.` after the `@`, THEN THE Pipeline_Stack SHALL fail synthesis with an error message that names the `alarm_email` context key.
6. THE Pipeline_Stack SHALL attach to the Alarm_Topic a topic policy that denies `sns:Publish` requests sent without TLS.
7. THE Pipeline_Stack SHALL allow the `cloudwatch.amazonaws.com` service principal to call `sns:Publish` on the Alarm_Topic, with a condition that restricts the source to the stack's AWS account.
8. IF server-side encryption is enabled on the Alarm_Topic, THEN THE Pipeline_Stack SHALL use a customer managed KMS key whose key policy allows the `cloudwatch.amazonaws.com` service principal to call `kms:Decrypt` and `kms:GenerateDataKey*`.
9. THE Pipeline_Stack SHALL obtain the Alarm_Email from the CDK context key `alarm_email`, for example `cdk deploy -c alarm_email=ops@example.com`.
10. IF `cdk.json` or `cdk.context.json` defines an `alarm_email` context value, THEN THE Infra_Test_Suite SHALL fail.
11. THE Pipeline_Stack SHALL output the Alarm_Topic ARN as the stack output `AlarmTopicArn`.
12. THE Infra_Test_Suite SHALL verify criteria 1 to 4, 6, 7, and 11 from templates synthesized with and without an Alarm_Email, and SHALL verify criterion 5 with an invalid Alarm_Email.

### Requirement 3: Least-privilege checks across all template policies

**User Story:** As a reviewer, I want the wildcard check to cover every identity and resource policy in the template, so that new resources such as the Teardown_Function and the Alarm_Topic cannot widen access unnoticed.

#### Acceptance Criteria

1. THE Infra_Test_Suite SHALL inspect every Template_Policy_Statement in templates synthesized with and without an Alarm_Email.
2. IF a Template_Policy_Statement has a `Resource` equal to `*` or a `Resource` list that contains `*`, THEN THE Infra_Test_Suite SHALL fail with a message that names the logical ID and the statement.
3. IF a Template_Policy_Statement in an `AWS::S3::BucketPolicy`, `AWS::SQS::QueuePolicy`, or `AWS::SNS::TopicPolicy` resource has `Effect` `Allow` and the principal `*` or `{"AWS": "*"}`, THEN THE Infra_Test_Suite SHALL fail with a message that names the logical ID and the statement.
4. THE Infra_Test_Suite SHALL assert that the synthesized template contains at least one `AWS::IAM::Policy` resource.

### Requirement 4: Benchmark run writes a report

**User Story:** As the project author, I want the load test to write a Markdown report from a real AWS run, so that every performance number in the Repository traces back to a measurement.

#### Acceptance Criteria

1. WHERE a report path is supplied, THE Load_Test_Script SHALL write the Benchmark_Report to the report path after all requested stages and checks finish.
2. WHERE a report path is supplied, THE Load_Test_Script SHALL record in the Run_Metadata the AWS region reported by the SDK client and the open shard count that the Kinesis stream description reports at run time.
3. WHERE a report path is supplied, THE Load_Test_Script SHALL record in the Run_Metadata the run start time in UTC as an ISO 8601 string ending in `Z`, the target rates, the stage duration in seconds, the simulated user count, the worker thread count, and the API probe sample count, with the sample count recorded as null when no API URL is supplied.
4. WHERE an Environment_Note is supplied, THE Load_Test_Script SHALL record the Environment_Note in the Run_Metadata.
5. WHERE DLQ verification and ramp stages are requested in one invocation, THE Load_Test_Script SHALL run the DLQ verification before the first ramp stage and record the DLQ_Check_Result in the same Run_Result.
6. THE Load_Test_Script SHALL limit the Run_Result to the fields that the Glossary defines for Run_Metadata, Stage_Result, and DLQ_Check_Result.
7. IF the run raises an exception before the Benchmark_Report is written, THEN THE Load_Test_Script SHALL leave any existing file at the report path unchanged and exit with a non-zero status.
8. WHEN the Load_Test_Script runs without a report path, THE Load_Test_Script SHALL print the same per-stage JSON lines and the same DLQ verification JSON as before this change.
9. IF a target rate is not a positive integer, or the stage duration is less than 1 second, THEN THE Load_Test_Script SHALL exit with a usage error before sending any record.

### Requirement 5: Benchmark report rendering

**User Story:** As a judge reading the Repository, I want the report to show what was measured, how, and with which configuration, so that I can interpret the numbers.

#### Acceptance Criteria

1. THE Report_Renderer SHALL compute the Benchmark_Report text only from the Run_Result argument, without file, network, or clock access.
2. WHEN the Report_Renderer receives two equal Run_Results, THE Report_Renderer SHALL return identical text for both.
3. THE Report_Renderer SHALL render a run metadata section that lists every Run_Metadata field.
4. THE Report_Renderer SHALL render one stage table row per Stage_Result, in Run_Result order, with one column per Stage_Result measurement.
5. IF a Stage_Result measurement is absent, null, NaN, or infinite, THEN THE Report_Renderer SHALL render the table cell as `n/a`.
6. THE Report_Renderer SHALL render every present measurement with the digits recorded in the Run_Result, without further rounding.
7. THE Report_Renderer SHALL render a methodology section that defines each Stage_Result measurement and its unit.
8. THE Report_Renderer SHALL state in the methodology section that server-side inference latency is measured inside the `/predict` handler and covers the DynamoDB query, the feature merge, and scoring; that client round-trip latency adds the network path between the load generator and the API; that the API is probed with sequential requests after each stage; that PutRecords latency is measured per call of up to 500 records; and that feature freshness can overstate ingestion lag by up to 999 ms because event timestamps are whole seconds.
9. WHERE the Run_Result contains a DLQ_Check_Result, THE Report_Renderer SHALL render the valid events sent, the events counted in DynamoDB, whether the Poison_Pill reached the DLQ, and the pass or fail outcome.
10. THE Report_Renderer SHALL embed the complete Run_Result in the Benchmark_Report as a fenced JSON block, storing NaN and infinite measurements as null.
11. WHEN the Report_Extractor parses text produced by the Report_Renderer, THE Report_Extractor SHALL return a Run_Result equal to the rendered Run_Result, for every Run_Result whose measurements are finite numbers or null (round trip).
12. WHEN the Environment_Note contains pipe characters, backticks, `#` characters, or line breaks, THE Report_Renderer SHALL render the Environment_Note without adding, removing, or splitting any heading, table row, or code fence of the Benchmark_Report.
13. IF the Run_Result contains no Stage_Result and no DLQ_Check_Result, THEN THE Report_Renderer SHALL raise ValueError.

### Requirement 6: Report integrity and documented latency figures

**User Story:** As the project author, I want automated checks that tie documented latency figures to the committed report, so that no unmeasured or placeholder number reaches the documentation.

#### Acceptance Criteria

1. WHILE `RESULTS.md` exists at the repository root, IF re-rendering the Run_Result that the Report_Extractor parses from `RESULTS.md` produces text that differs from `RESULTS.md` after CRLF line endings are normalized to LF, THEN THE Docs_Consistency_Tests SHALL fail.
2. WHILE `RESULTS.md` exists at the repository root, IF a Latency_Claim states a number that differs from every millisecond measurement in the Run_Result embedded in `RESULTS.md`, THEN THE Docs_Consistency_Tests SHALL fail with a message that names the file, the line number, and the number.
3. WHILE `RESULTS.md` does not exist at the repository root, IF the README or a Notes_Docs file contains a Latency_Claim, THEN THE Docs_Consistency_Tests SHALL fail with a message that names the file, the line number, and the number.
4. IF a line of the README or of a Notes_Docs file contains a Latency_Claim and no link to `RESULTS.md`, THEN THE Docs_Consistency_Tests SHALL fail.
5. THE Docs_Consistency_Tests SHALL run offline as part of the existing `pytest` run in CI.

### Requirement 7: AWS benchmark runbook

**User Story:** As the project author, I want a step-by-step guide for the one real AWS run, so that I can deploy, measure, commit the report, and tear down in one session.

#### Acceptance Criteria

1. THE README SHALL document the runbook setup steps in this order: deploy the Pipeline_Stack with an optional Alarm_Email, confirm the SNS subscription email, record the stack outputs, and upload `models/model.json` to the Model_Bucket.
2. THE README SHALL document the runbook measurement steps in this order: start the API on a host in the same AWS region as the DynamoDB table, run the Load_Test_Script with DLQ verification, an Environment_Note, and the report path `RESULTS.md`, review `RESULTS.md`, update the README Latency_Claims from `RESULTS.md`, and commit both files.
3. THE README SHALL document the runbook teardown steps in this order: stop the API host, run `cdk destroy`, and run a command that confirms the stack no longer exists.
4. THE README SHALL give an `aws cloudwatch set-alarm-state` command that sends a test notification through the Alarm_Topic.
5. THE README SHALL list the billable resources that the runbook creates and SHALL describe how to find and delete CloudWatch Logs log groups that the stack's functions create at run time and that `cdk destroy` leaves behind.
6. THE README SHALL state that `RESULTS.md` is written only by the Load_Test_Script and that the Docs_Consistency_Tests fail when the file is edited by hand.

### Requirement 8: Bundled model matches the default training run

**User Story:** As a judge, I want the bundled model and the README training figures to match the default training command, so that the documented model quality is reproducible.

#### Acceptance Criteria

1. THE Bundled_Model SHALL contain, excluding the `version` field, the coefficients and intercept produced by the Default_Training_Run within an absolute tolerance of 0.001, and the means and scales within an absolute tolerance of 0.000001.
2. THE README SHALL state the train sample count, the test sample count, and the test AUC printed by the Default_Training_Run, and SHALL state that the figures come from synthetic data with a time-based split.
3. IF a Bundled_Model parameter differs from the Default_Training_Run output by more than the tolerances in criterion 1, THEN THE Training_Consistency_Test SHALL fail.
4. IF the README test AUC differs from the Default_Training_Run test AUC by more than 0.001, or a README sample count differs from the corresponding Default_Training_Run sample count, THEN THE Training_Consistency_Test SHALL fail.
5. THE Training_Consistency_Test SHALL run offline and complete within 60 seconds on the CI runner.
6. THE Training_Script SHALL keep writing the Model_Artifact as JSON accepted by `LogisticModel.from_dict`.

### Requirement 9: README and notes accuracy

**User Story:** As a judge, I want the README statements about tests, permissions, teardown, alarms, and failure handling to match the code, so that I can trust the rest of the documentation.

#### Acceptance Criteria

1. THE README SHALL state the number of tests that `pytest --collect-only -q` reports at the commit that updates the README, and SHALL list property-based tests among the test categories.
2. THE README SHALL describe the wildcard check as covering every Template_Policy_Statement, and SHALL state that the AWS managed policy `AWSLambdaBasicExecutionRole` attached to the Lambda roles allows CloudWatch Logs actions on all resources.
3. THE README SHALL state that `cdk destroy` empties the versioned Model_Bucket through the Teardown_Function.
4. THE README SHALL describe in its Alarms section the Alarm_Topic, the `alarm_email` context key, the TLS-only topic policy, and the subscription confirmation step.
5. THE README SHALL list in its correctness guarantees every Poison_Pill category that reaches the DLQ, including JSON nested beyond the parser's recursion limit and timestamps greater than MAX_TIMESTAMP, and SHALL state that DLQ delivery is at-least-once with the sequence number as the deduplication key.
6. THE Notes_Docs SHALL carry the corrections of criteria 2 to 5 wherever the Notes_Docs make the same statements.
7. THE Notes_Docs file `notes/README_CN.md` SHALL reference the guide at its actual path `notes/GUIDE_ELI13_EN_CN.md`.

### Requirement 10: Property-based test infrastructure

**User Story:** As a maintainer, I want property-based tests that run offline and reproducibly in CI, so that pipeline invariants are checked across many generated inputs on every push.

#### Acceptance Criteria

1. THE Repository SHALL declare `hypothesis` as a development dependency in `requirements-dev.txt` and in the `dev` extra of `pyproject.toml`.
2. THE Property_Test_Suite SHALL contain property tests for Requirements 11 to 17 and for criteria 5.11 and 5.12.
3. THE Property_Test_Suite SHALL run without network access and without AWS credentials, using in-memory fakes for DynamoDB and SQS.
4. THE Property_Test_Suite SHALL use a fake DynamoDB table that rejects every numeric attribute value that the boto3 DynamoDB serializer rejects.
5. THE Property_Test_Suite SHALL use a fake SQS queue that rejects message bodies larger than 262,144 bytes in UTF-8 and message bodies that contain characters outside the SQS_Allowed_Characters.
6. WHILE the environment variable `CI` equals `true`, THE Property_Test_Suite SHALL generate examples deterministically.
7. WHILE the environment variable `CI` equals `true`, THE Property_Test_Suite SHALL run at least 100 examples per property test with no per-example deadline.
8. THE Property_Test_Suite SHALL complete within 60 seconds of wall-clock time on the CI runner.
9. THE Property_Test_Suite SHALL name, in each property test's docstring, the acceptance criteria that the property test validates.
10. THE Repository SHALL list the `.hypothesis/` directory in `.gitignore`.
11. THE CI SHALL run the Property_Test_Suite on Python 3.11 and on Python 3.12.

### Requirement 11: Event validation contract

**User Story:** As a pipeline developer, I want `validate_event` to accept exactly the documented schema and to signal every other input with ValueError, so that every caller can route bad input with one exception type.

#### Acceptance Criteria

1. IF the Event_Validator rejects a value that `json.loads` can return, THEN THE Event_Validator SHALL raise ValueError and no other exception type.
2. IF the `event_type` field is a JSON array or a JSON object, THEN THE Event_Validator SHALL raise ValueError.
3. IF the `timestamp` field is greater than MAX_TIMESTAMP, THEN THE Event_Validator SHALL raise ValueError.
4. WHEN the Event_Validator accepts a value, THE Event_Validator SHALL return a dictionary with exactly the keys `user_id`, `event_type`, and `timestamp`, holding the input values of those keys.
5. WHEN the Event_Validator receives an event that the Event_Validator returned earlier, THE Event_Validator SHALL return an equal event (idempotence).
6. WHEN the Training_Script reads an `--events` line that `json.loads` fails to parse or that the Event_Validator rejects, THE Training_Script SHALL skip the line and continue with the next line.

### Requirement 12: Bucket aggregation invariants

**User Story:** As a pipeline developer, I want in-memory pre-aggregation to conserve events and to be independent of arrival order, so that batching never changes stored features.

#### Acceptance Criteria

1. WHEN the Bucket_Aggregator aggregates a list of (sequence number, Valid_Event) pairs, THE Bucket_Aggregator SHALL produce Buckets whose `total_events` values sum to the length of the list.
2. WHEN the Bucket_Aggregator aggregates a list of pairs, THE Bucket_Aggregator SHALL produce Buckets in which `view_count + click_count + purchase_count` equals `total_events`.
3. WHEN the Bucket_Aggregator aggregates a list of pairs, THE Bucket_Aggregator SHALL place each pair in the Bucket keyed by the event's `user_id` and `timestamp // 60`, and SHALL list each pair's sequence number exactly once, in input order, in the `sequence_numbers` of that Bucket.
4. WHEN the Bucket_Aggregator aggregates a list of pairs, THE Bucket_Aggregator SHALL set each Bucket's `last_event_ts` to the maximum timestamp of the Bucket's events.
5. WHEN the input list is reordered, THE Bucket_Aggregator SHALL produce the same Bucket keys and, for each Bucket, the same counters, the same `last_event_ts`, and the same set of sequence numbers.
6. WHEN exactly one event in a Bucket has the Bucket's maximum timestamp, THE Bucket_Aggregator SHALL set the Bucket's `last_event_type` to the `event_type` of that event for every input order.
7. WHEN several events in a Bucket share the Bucket's maximum timestamp, THE Bucket_Aggregator SHALL set the Bucket's `last_event_type` to the `event_type` of the last of those events in input order.

### Requirement 13: Replay idempotency under Kinesis redelivery

**User Story:** As a pipeline operator, I want retries after partial batch failures to leave DynamoDB exactly as if each record were applied once, so that throttling never inflates features.

#### Acceptance Criteria

1. WHEN all records of one shard are delivered to the Stream_Consumer in batches of 1 to 100 records under Kinesis_Redelivery with a finite number of transient DynamoDB write failures, THE Stream_Consumer SHALL leave each Bucket's `total_events`, `view_count`, `click_count`, and `purchase_count` equal to the counts over the distinct Valid_Events of that Bucket.
2. WHEN delivery completes as described in criterion 1, THE Stream_Consumer SHALL leave each Bucket's `last_event_ts` equal to the maximum timestamp among the Bucket's Valid_Events.
3. WHEN delivery completes as described in criterion 1, THE Stream_Consumer SHALL leave each Bucket's `last_event_type` equal to the value that the Bucket_Aggregator computes for the Bucket's Valid_Events in sequence-number order.
4. WHEN the same batch is delivered twice in a row without failures, THE Stream_Consumer SHALL leave every DynamoDB item unchanged by the second delivery.
5. WHEN a Bucket write fails with a transient error, THE Stream_Consumer SHALL report in batchItemFailures every sequence number of the Bucket's records in the batch and no sequence number of a Bucket whose write succeeded.
6. WHEN the Stream_Consumer returns batchItemFailures, THE Stream_Consumer SHALL list only sequence numbers of records in the current batch, each at most once, in batch order.

### Requirement 14: Poison-pill isolation

**User Story:** As a pipeline operator, I want every malformed record routed to the DLQ without failing the batch, so that one bad record cannot stall a shard or drop valid events.

#### Acceptance Criteria

1. WHEN a batch that mixes Poison_Pills and Valid_Events is processed and every DLQ send and DynamoDB write succeeds, THE Stream_Consumer SHALL return an empty batchItemFailures list.
2. WHEN a batch is processed as described in criterion 1, THE Stream_Consumer SHALL count each Valid_Event of the batch exactly once in DynamoDB.
3. WHEN a batch is processed as described in criterion 1, THE Stream_Consumer SHALL send exactly one DLQ message per Poison_Pill, carrying the Poison_Pill's sequence number, partition key, and error reason.
4. WHEN a Poison_Pill payload decodes as UTF-8, THE Stream_Consumer SHALL include in the DLQ message the decoded payload text or, when criterion 8 requires truncation, a prefix of the decoded payload text.
5. IF a Poison_Pill payload fails base64 or UTF-8 decoding, THEN THE Stream_Consumer SHALL include the record data in the DLQ message in the form `<base64:...>`, truncated to a prefix when criterion 8 requires truncation.
6. IF a record payload is JSON nested deeper than the recursion limit of the Python JSON parser, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill.
7. IF a record payload has a `timestamp` greater than MAX_TIMESTAMP, THEN THE Stream_Consumer SHALL handle the record as a Poison_Pill.
8. THE Stream_Consumer SHALL limit each DLQ message body to at most 262,144 bytes in UTF-8 by truncating the raw payload.
9. THE Stream_Consumer SHALL compose each DLQ message body only of SQS_Allowed_Characters.
10. IF a DLQ send fails, THEN THE Stream_Consumer SHALL report the Poison_Pill's sequence number in batchItemFailures.
11. WHEN Kinesis_Redelivery delivers a Poison_Pill more than once, THE Stream_Consumer SHALL send one DLQ message per delivery, each carrying the same sequence number.

### Requirement 15: Sliding-window features and query boundary

**User Story:** As an ML engineer, I want the sliding-window merge and the query start minute checked over generated buckets and times, so that serving features stay correct at window edges.

#### Acceptance Criteria

1. WHEN the Feature_Builder merges Buckets for query time `now` and a lookback of L minutes with 1 ≤ L ≤ 60, THE Feature_Builder SHALL set `view_count_5m`, `click_count_5m`, `purchase_count_5m`, and `total_events_5m` to the sums of the matching counters over the Active_Buckets.
2. WHEN the Feature_Builder merges Buckets as described in criterion 1, THE Feature_Builder SHALL set `active_buckets` to the number of Active_Buckets.
3. WHEN the Feature_Builder merges Buckets as described in criterion 1, THE Feature_Builder SHALL set `ctr_5m` to `click_count_5m / max(view_count_5m, 1)` and `events_per_min_5m` to `total_events_5m / L`.
4. WHILE at least one Active_Bucket exists, THE Feature_Builder SHALL return a `recency_sec` between 0 and 60 × L inclusive and a `feature_freshness_ms` that is null or at least 0.
5. WHILE no Active_Bucket exists, THE Feature_Builder SHALL return zero for every counter feature and null for `recency_sec`, `last_event_ts`, and `feature_freshness_ms`.
6. WHEN the input Buckets have distinct `window_min` values and each Bucket's `last_event_ts` lies within the Bucket's own minute, THE Feature_Builder SHALL return features that do not depend on the order of the input Buckets.
7. WHEN `to_model_input` converts features returned by the Feature_Builder, THE Feature_Builder SHALL return a vector of `len(MODEL_FEATURES)` finite floats whose `recency_sec` entry lies between 0 and 60 × L inclusive.
8. WHEN the Query_Boundary computes the start minute for query time `now` and a lookback of L minutes, THE Query_Boundary SHALL return a minute less than or equal to `floor(ts) // 60` for every event timestamp `ts` with `now − 60 × L ≤ ts ≤ now`.
9. WHEN the Query_Boundary computes the start minute for query time `now` and a lookback of L minutes, THE Query_Boundary SHALL return the window minute that contains the instant `now − 60 × L`.

### Requirement 16: Sequence number ordering

**User Story:** As a pipeline developer, I want padded sequence numbers to sort in numeric order, so that the `max_seq` watermark never misjudges a replay.

#### Acceptance Criteria

1. WHEN the Sequence_Padder pads two decimal sequence numbers of 1 to SEQ_WIDTH digits, THE Sequence_Padder SHALL return strings whose lexicographic order equals the numeric order of the two inputs.
2. WHEN the Sequence_Padder pads a decimal sequence number of 1 to SEQ_WIDTH digits, THE Sequence_Padder SHALL return a string of exactly SEQ_WIDTH digits whose integer value equals the integer value of the input.

### Requirement 17: Model scoring bounds and artifact round trip

**User Story:** As an ML engineer, I want scoring to stay within [0, 1] and artifacts to survive serialization unchanged, so that the API never returns an invalid probability or a silently altered model.

#### Acceptance Criteria

1. WHEN the Model_Scorer scores a vector of `len(MODEL_FEATURES)` finite values whose Linear_Score is not NaN, THE Model_Scorer SHALL return a probability p with 0.0 ≤ p ≤ 1.0.
2. IF the Linear_Score is NaN, THEN THE Model_Scorer SHALL raise ValueError.
3. IF the input vector contains a NaN or infinite value, THEN THE Model_Scorer SHALL raise ValueError.
4. WHEN a model accepted by `from_dict` is converted with `to_dict`, serialized with `json.dumps`, and loaded with `from_json`, THE Model_Scorer SHALL produce a model equal to the original model (round trip).
