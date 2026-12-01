# Implementation Plan: Pipeline Hardening

## Overview

This plan implements the approved `pipeline-hardening` requirements and Python design in dependency order. It establishes reproducible dependencies and strict offline test support first, fixes shared contracts before integrating Lambda and FastAPI, adds the bounded Render Free demo, completes infrastructure/reporting/training work, then adds the 30 required correctness properties, documentation checks, and CI gates. Every autonomous task is required. No task creates `RESULTS.md`, invents a Render URL, changes account metadata, or claims a local Docker build succeeded.

## Tasks

- [x] 1. Establish dependency and offline-test foundations
  - [x] 1.1 Add portable dependency constraints and synchronize declarations
    - Create `constraints.txt` with the compatible Python 3.11/3.12 ranges from the design for runtime, training, CDK, testing, YAML parsing, Hypothesis, Ruff, coverage, and pip-audit dependencies; use no hashes, URLs, wheels, or platform-specific pins.
    - Update `requirements.txt`, `requirements-dev.txt`, and `pyproject.toml` so direct runtime and development dependencies use matching lower and upper bounds and local installs consistently apply `-c constraints.txt`.
    - Add `tests/test_dependencies.py` to parse all dependency surfaces, compare normalized names/extras and ranges, reject unbounded or hash-based declarations, and verify the TestClient-compatible FastAPI/Starlette floor.
    - _Requirements: 10.1, 23.1, 23.2, 23.3, 23.4, 23.5_

  - [x] 1.2 Configure deterministic Hypothesis execution and offline isolation
    - Register the `property` marker and Hypothesis profiles in `tests/conftest.py`; when `CI=true`, use deterministic generation, at least 100 examples per property, `deadline=None`, and no example database.
    - Add `.hypothesis/` to `.gitignore` without ignoring `.kiro/`; provide reusable injected clocks and test guards that reject functional-test network access and sleeping in time-dependent tests.
    - Add focused configuration tests that verify the active CI profile, marker, cache exclusion, network isolation, and fake-clock contract on Python 3.11 and 3.12.
    - _Requirements: 10.6, 10.7, 10.8, 10.10, 10.11, 10.12, 23.10_

  - [x] 1.3 Add strict reusable DynamoDB, SQS, and Kinesis test helpers
    - Create `tests/property_helpers.py` with deterministic Kinesis record builders, defensive state snapshots, failure schedules, and in-memory DynamoDB and SQS fakes.
    - Pass every fake DynamoDB key and numeric expression value through boto3 `TypeSerializer` before mutation; reject every body above 262,144 UTF-8 bytes or containing a character outside `SQS_Allowed_Characters` before the fake SQS queue captures it.
    - Add focused helper tests proving rejection happens before mutation, snapshots cannot mutate stored state, and the helpers need no credentials, endpoints, or network calls.
    - _Requirements: 10.3, 10.4, 10.5_

- [x] 2. Fix shared validation, feature, model, and training contracts
  - [x] 2.1 Centralize user IDs, event validation, and fixed query boundaries
    - Update `shared/features.py` with `USER_ID_PATTERN`, `MAX_USER_ID_LENGTH`, `MAX_TIMESTAMP`, `FIXED_LOOKBACK_MINUTES`, `validate_user_id`, and `get_query_boundary` as the shared ingestion/serving contract.
    - Make `validate_event` total over values returned by `json.loads`: reject non-object inputs, array/object event types, invalid user IDs, booleans/non-integers, timestamps outside `1..MAX_TIMESTAMP`, and normalize every rejection to `ValueError`; accepted output must contain exactly the three normalized fields and be idempotent.
    - Extend `tests/test_features.py` with boundary, exception-type, extra-key, shared-pattern, and exact fixed-boundary examples.
    - _Requirements: 11.1, 11.2, 11.3, 11.4, 11.5, 11.6, 11.9, 15.1_

  - [x] 2.2 Make aggregation and feature construction use the approximate fixed window
    - Update `aggregate_batch_by_bucket`, `build_sliding_window_features`, and `to_model_input` in `shared/features.py` to preserve the ordered tie rules, filter by inclusive active minute keys, ignore future/old buckets, divide events by five, and return deterministic last-event fields independent of bucket order.
    - Preserve the documented whole-oldest-minute behavior, null empty-state fields, non-negative freshness, recency below 360 seconds for active buckets, and a finite `MODEL_FEATURES` vector whose recency is clamped to 0 through 300 seconds.
    - Extend `tests/test_features.py` with conservation, ordering/tie, empty-window, future-minute, all 60 cutoff offsets, distinct-minute permutation, and finite-vector examples.
    - _Requirements: 12.1, 12.2, 12.3, 12.4, 12.5, 12.6, 12.7, 15.5, 15.6, 15.7, 15.8, 15.9, 15.10, 15.11, 15.12, 15.13_

  - [x] 2.3 Enforce metadata-rich JSON model artifacts and bounded scoring
    - Add immutable artifact metadata support to `shared/model.py` and require schema version 1, five-minute lookback, 600-second label horizon, synthetic-data marker, seed, complete training configuration, non-empty model version, finite metrics, exact feature order, and consistent vector lengths.
    - Normalize numeric conversion failures to `ValueError`, reject non-finite model inputs and NaN linear scores, preserve stable 0/1 saturation when finite arithmetic overflows, and round-trip all metadata through `to_dict`, `json.dumps`, and `from_json`.
    - Extend `tests/test_model.py` with missing/malformed metadata, dimension, non-finite, conversion, overflow, saturation, and complete JSON round-trip cases.
    - _Requirements: 8.2, 8.3, 8.8, 17.1, 17.2, 17.3, 17.4, 17.5, 17.6, 18.9_

  - [x] 2.4 Make training input and artifact generation deterministic
    - Extract a reusable JSONL loader in `scripts/train_model.py` that skips blank, malformed, parser-over-nested, and schema-invalid lines while retaining valid normalized events in source order.
    - Emit only positive integer epoch-second events, write the complete default training configuration and same-run metrics into artifact metadata, and derive `model_version` from canonical model content rather than wall-clock time.
    - Extend `tests/test_training.py` with invalid-line continuation, deterministic repeated temporary outputs, epoch-second producers, metadata completeness, and `LogisticModel` acceptance; do not replace `models/model.json` in this task.
    - _Requirements: 8.2, 8.3, 8.8, 11.7, 14.21_

- [x] 3. Integrate event-time safety, poison isolation, replay, and sequence ordering
  - [x] 3.1 Refactor Lambda handling behind an injected batch processor
    - Introduce `process_batch` in `lambda_fn/lambda_function.py` with injected DynamoDB table, SQS client, DLQ URL, and `ProcessClock`; keep `lambda_handler` as the thin AWS dependency wrapper.
    - Capture processing time once, use strict base64/UTF-8/JSON/schema stages, isolate parser recursion and timestamps above `MAX_TIMESTAMP`, reject timestamps beyond the five-minute future allowance, and classify processing-time millisecond timestamps with the sanitized epoch-seconds reason.
    - Extend `tests/test_lambda.py` with boundary timestamps, injected-clock behavior, malformed categories, mixed valid/poison batches, and continuation after each poison record.
    - _Requirements: 14.1, 14.2, 14.3, 14.4, 14.5, 14.6, 14.9, 14.10_

  - [x] 3.2 Build bounded digest-and-preview DLQ envelopes
    - Add a pure DLQ envelope builder that hashes the complete `Payload_Digest_Input`, retains a complete-or-prefix preview capped at 4,096 code points and 16,384 source UTF-8 bytes, sets truncation exactly, and emits only the required allowlisted fields with sanitized reasons.
    - Serialize compact ASCII JSON with no `raw_payload`, non-finite value, disallowed SQS character, or body above 262,144 UTF-8 bytes; keep source ARN optional and receive time clock-derived.
    - Extend `tests/test_lambda.py` with valid text, strict-base64 fallback, invalid UTF-8, control characters, CJK, emoji, hostile large input, exact digest/truncation checks, final size checks, and failed-send behavior using the strict SQS fake.
    - _Requirements: 14.7, 14.8, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.17, 14.20_

  - [x] 3.3 Complete one-shard replay idempotency and 129-digit watermarks
    - Set `SEQ_WIDTH=129`; make `pad_seq` accept only one through 129 ASCII decimal digits and reject empty, signed, whitespace, Unicode-digit, non-decimal, or over-width input.
    - Preserve conditional watermark retry behavior, event-time bucket writes, maximum timestamps, equal-time sequence ordering, exact TTL formula, poison redelivery identity, and unique current-batch failure identifiers in batch order.
    - Extend `tests/test_lambda.py` with duplicate delivery, lowest-failure redelivery, transient bucket failure convergence, late/out-of-order/allowed-future visibility, 129-digit boundaries, DLQ redelivery, and exact ordered failure cases.
    - _Requirements: 13.1, 13.2, 13.3, 13.4, 13.5, 13.6, 14.18, 15.16, 15.17, 15.18, 15.19, 15.21, 16.1, 16.2, 16.3, 16.4_

- [x] 4. Make local demo state deterministic, bounded, and clock-driven
  - [x] 4.1 Refactor the local backend around owned dependencies and hard capacity bounds
    - Update `api/local_backend.py` so each `LocalKinesisPipeline` owns its clock, re-entrant lock, RNG, table, archive, DLQ, counters, sequence state, and injected `process_batch` dependencies instead of swapping Lambda globals.
    - Parse positive local capacity settings, physically purge observed expired buckets, cap all three collections, and deterministically evict the bucket with minimum `(expires_at, user_id, window_min)` or the oldest archive/DLQ insertion.
    - Add `tests/test_local_backend.py` cases for concurrent isolation, non-mutating readiness, TTL purge, deterministic capacity ties, defensive snapshots, invalid configuration, and no sleeping.
    - _Requirements: 10.12, 20.3, 21.1, 21.9, 21.10, 21.11, 21.16, 21.17_

  - [x] 4.2 Add idempotent seeding, complete reset, and one shared token bucket
    - Implement `seed_once`, reset, generation/seed metadata, deterministic RNG reset, and exactly six views plus two clicks for `demo-user-1` at one injected clock second with no purchase.
    - Add one process-local token bucket shared by every mutation route, with validated positive capacity/window settings, integer retry delay calculation, and reservation before any state mutation; reset must clear all state and reinitialize the limiter as designed before reseeding once.
    - Extend `tests/test_local_backend.py` with repeated seeding, arbitrary pre-reset state, reset idempotence boundaries, refill/denial traces, unchanged-state denials, and shared-budget cases.
    - _Requirements: 21.2, 21.3, 21.6, 21.10, 21.13, 21.14, 21.16, 21.17_

- [x] 5. Implement fixed-window API, health, routing, and safe public errors
  - [x] 5.1 Enforce shared user IDs, bounded queries, model compatibility, and fixed scoring
    - Refactor `api/app.py` to construct one dependency-owned `AppServices` value, validate model metadata before serving, and use the shared user-ID helper and one captured query time.
    - Accept only omitted or integer `lookback_minutes=5`; query `user_id` plus inclusive `window_min BETWEEN lower AND upper` with `Limit=6`, no pagination, and no backend call on invalid input; return `conversion_score` and exact Window Metadata, never `purchase_probability`.
    - Return a stable generic `feature_store_unavailable` 503 on AWS query/invariant failures while logging structured server-side context without exposing SDK text or resource identifiers.
    - Extend `tests/test_api.py` with query-expression spies, future-bucket exclusion, pre-query 422 cases, model-startup mismatch, response schema, and hostile SDK exception tests.
    - _Requirements: 11.8, 11.9, 15.1, 15.2, 15.3, 15.4, 18.1, 18.2, 18.3, 18.5, 18.6, 18.9, 18.10, 18.11, 20.7, 20.8, 20.9_

  - [x] 5.2 Add root redirect, separate liveness/readiness, and compatibility health
    - Make `GET /` return an exact 307 redirect to `/dashboard`; make `/health/live` dependency-free and implement `/health/ready` plus `/health` through the same readiness function and public response schema.
    - Use a non-mutating local readiness check and an AWS DynamoDB query with a fixed valid key, `Limit=1`, no pagination, short connect/read timeouts, and one total attempt; return only `service_not_ready` with a stable generic message on failure.
    - Extend `tests/test_api.py` with non-following redirect assertions, exploding dependency liveness, local/AWS ready and failed probes, exact `/health` alias comparisons, structured log checks, and response secret/ARN/URL/trace rejection.
    - _Requirements: 20.1, 20.2, 20.3, 20.4, 20.5, 20.6, 20.8, 20.9, 20.10_

  - [x] 5.3 Wire bounded local demo mutations, reset, and read availability
    - Add/reset the local-only demo routes through `AppServices`; keep reset hidden in AWS mode and hide all other mutation routes unless explicitly enabled with required stream configuration.
    - Validate burst counts before limiter reservation, apply the shared limiter to event/burst/poison/replay/reset, return 429 with integer `Retry-After` before mutation, and keep root/dashboard/health/prediction/stats available while mutations are blocked.
    - Emit positive integer epoch-second demo events and expose only safe ephemeral state metadata and aggregate counters from `/demo/stats`.
    - Extend `tests/test_api.py` with local/AWS route visibility, deterministic reset/reseed, invalid burst no-op, shared throttling, read availability under throttling, and clock-injected timestamps.
    - _Requirements: 14.21, 21.2, 21.3, 21.5, 21.6, 21.7, 21.8, 21.12, 21.13, 21.14, 21.15, 21.16, 21.17_

- [x] 6. Add portable Render container startup and a static Blueprint
  - [ ] 6.1 Add the validated one-worker launcher and constrained non-root container
    - Create `scripts/start_api.py` to parse `PORT` as an integer in `1..65535`, default to 8000 when absent, and run Uvicorn on `0.0.0.0` with exactly one worker.
    - Update `Dockerfile` to install through `constraints.txt`, copy the launcher, retain a non-root runtime user, use the launcher as `CMD`, and make the health check target the validated assigned port and `/health/ready`.
    - Add static/launcher tests that inspect the Dockerfile and invoke the launcher with a mocked Uvicorn call; do not start a container or claim a local Docker build because the local daemon is unavailable.
    - _Requirements: 19.7, 19.8, 19.9, 19.10, 23.3, 23.11_

  - [ ] 6.2 Add the single-service Render Free Blueprint and repository checks
    - Create root `render.yaml` with exactly one Docker web service, `plan: free`, the root Dockerfile, `/health/ready`, and explicit non-secret Local Mode, seed, public-demo, and deterministic-seed values.
    - Declare no generated URL, account/email value, secret, disk, database, second service, or code-level assumption tied to the Free plan so an Always-On upgrade changes only `plan`.
    - Add YAML structure tests for service count/type/runtime/plan, health path, safe environment values, absence of prohibited resources/data, and plan-only portability.
    - _Requirements: 19.1, 19.2, 19.3, 19.4, 19.5, 19.6, 19.10, 22.9_

- [ ] 7. Polish the public-demo dashboard without weakening output safety
  - Update `api/dashboard.html` to show the fixed approximate five-minute window, first-purchase conversion score wording, ten-minute synthetic-data horizon, Render Free sleep/reset notice, generation/seed metadata, reset control, and mutation-rate feedback without any probability label or alternate lookback selector.
  - Render complete sanitized DLQ reasons and `payload_preview` through `textContent` or complete escaping, display the digest/truncation metadata as appropriate, and remove every `raw_payload` dependency.
  - Add focused dashboard tests for forbidden wording, fixed controls, visible ephemeral/fake-data limitations, hostile full-value HTML escaping, reset behavior hooks, and continued prediction display during mutation throttling.
  - _Requirements: 9.9, 9.11, 9.12, 9.13, 9.15, 9.16, 14.19, 15.14, 15.20, 18.4, 18.7, 18.8, 21.4, 22.6, 22.7_

- [ ] 8. Harden synthesized AWS infrastructure before public documentation
  - [ ] 8.1 Enforce one shard and verify serving TTL infrastructure
    - Reject every `shard_count` other than one in `infra/pipeline_stack.py` before stream construction and retain exactly one provisioned shard; keep DynamoDB TTL on `expires_at`.
    - Extend `tests/test_infra.py` with valid/invalid shard synthesis, exact stream mode/count, and TTL attribute assertions.
    - _Requirements: 13.7, 13.8, 15.22_

  - [ ] 8.2 Make versioned model-bucket teardown complete and least-privileged
    - Enable the CDK-managed object/version/delete-marker cleanup for the versioned model bucket while retaining SSE-S3, blocked public access, SSL enforcement, and destructive demo removal policy.
    - Extend `tests/test_infra.py` to identify the teardown custom resource/provider and prove its role alone receives bucket-emptying actions on only the exact bucket and object ARNs.
    - _Requirements: 1.1, 1.2, 1.3, 1.4_

  - [ ] 8.3 Add one TLS-only alarm topic with optional context email
    - Add a pure `alarm_email` validator, read only the CDK context key, create one unencrypted standard SNS topic, attach all three alarm actions, allow account-scoped CloudWatch publish to the exact ARN, deny non-TLS publish, conditionally add one email subscription, and output `AlarmTopicArn`.
    - Extend `tests/test_infra.py` with no-email, valid-email, and required invalid-predicate synthesis; verify zero/one subscription, all actions, policy conditions, no SNS KMS configuration, output, and no persisted email in CDK configuration files.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.6, 2.7, 2.8, 2.9, 2.10, 2.11, 2.12_

  - [ ] 8.4 Scan every required synthesized identity and resource policy
    - Replace IAM-only checks with a reusable iterator over IAM policies, managed policies, role inline policies, and S3/SQS/SNS resource policies in templates synthesized with and without email context.
    - Reject scalar/list wildcard resources everywhere and wildcard principals on resource-policy `Allow` statements while permitting the exact-resource TLS `Deny`; include logical ID and statement in every failure.
    - Add synthetic negative fixtures and verify each real template contains at least one `AWS::IAM::Policy`.
    - _Requirements: 3.1, 3.2, 3.3, 3.4_

- [x] 9. Build the pure benchmark report engine before load-test orchestration
  - [x] 9.1 Add allowlisted result schemas and deterministic report rendering
    - Create `scripts/benchmark_report.py` with exact `RunMetadata`, `StageResult`, `DLQCheckResult`, and `RunResult` validation and a renderer with fixed metadata, stage, optional DLQ, methodology, and embedded JSON sections.
    - Keep rendering independent of filesystem, environment, clock, SDK, and network; preserve finite digit representations, render absent/non-finite measurements as `n/a`, encode non-finite JSON values as null, and reject a result with neither stage nor DLQ data.
    - Add `tests/test_benchmark_report.py` examples for schema allowlists, deterministic ordering, all methodology definitions/boundaries, absent/non-finite cells, DLQ outcomes, and empty-result rejection.
    - _Requirements: 4.6, 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.8, 5.9, 5.10, 5.13_

  - [x] 9.2 Add strict extraction and structure-safe environment notes
    - Extract exactly one canonical fenced result block, validate it back into the allowlisted schema, and preserve the original environment note while escaping its visible Markdown table representation.
    - Extend `tests/test_benchmark_report.py` with finite/null round trips, insertion-order determinism, malformed/ambiguous blocks, CRLF handling, and arbitrary Unicode, pipe, backtick, heading, carriage-return, and line-feed notes that cannot alter headings, rows, or fences.
    - _Requirements: 5.2, 5.10, 5.11, 5.12_

- [x] 10. Integrate report generation into the load-test control flow
  - [x] 10.1 Validate CLI inputs before clients and preserve no-report output
    - Refactor `scripts/load_test.py` into testable parsing/orchestration helpers; add `--report`, `--environment-note`, and combined DLQ-plus-ramp operation.
    - Reject non-positive rates and sub-one-second durations before constructing or using a send-capable client; preserve existing per-stage and DLQ JSON console shapes when no report path is supplied.
    - Add `tests/test_load_test.py` with mocked no-send invalid cases, ramp-only, DLQ-only, combined order, at-most-500-record calls, epoch-second events, and legacy output assertions.
    - _Requirements: 4.5, 4.8, 4.9, 14.21_

  - [x] 10.2 Collect complete metadata and replace reports only after total success
    - Read the SDK client region and live open shard count; record the UTC `Z` start time, rates, duration, users, workers, nullable API sample count, optional environment note, ordered stages, and optional DLQ result using only allowlisted fields.
    - Run DLQ verification before ramps, render only after all requested work succeeds, and write through a flushed temporary sibling followed by atomic replacement; clean temporary files and preserve any destination on every pre-replace failure.
    - Add mocked tests for exact metadata/key sets, no-API nulls, execution order, successful replacement, every injected failure boundary, cleanup, and non-zero propagation; tests must use temporary paths and never create repository-root `RESULTS.md`.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7_

- [x] 11. Establish training consistency before replacing the bundled artifact
  - [x] 11.1 Add the default-run consistency mechanism against temporary artifacts
    - Create `tests/test_training_consistency.py` helpers that run the exact default training configuration to a temporary path with a 60-second timeout, parse stdout metrics/artifact metadata, parse the stable README training sentence, and compare parameters with the required field-specific tolerances.
    - Prove the mechanism detects coefficient/intercept, mean/scale, sample-count, AUC, metadata, timeout, malformed JSON, and model-loader failures using temporary fixtures; exclude only content-derived model version from default-run parameter comparison.
    - Do not change `models/model.json` or copy baseline numbers from the design in this task.
    - _Requirements: 8.1, 8.3, 8.4, 8.5, 8.6, 8.7_

  - [x] 11.2 Regenerate the bundled artifact from the verified default command
    - Run the real default training command once, replace all of `models/model.json` with its accepted JSON output, and update the stable README sentence with the emitted train count, test count, AUC, synthetic-data source, and time-based split.
    - Turn the repository consistency test green against that same command and verify both `LogisticModel.from_dict` and `from_json`; do not adjust defaults to match the stale artifact or hand-enter figures from the specification.
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6, 8.7, 8.8_

- [x] 12. Checkpoint - Ensure focused implementation tests pass
  - Run the focused dependency, shared, Lambda, local-backend, API, deployment-structure, infrastructure, benchmark, load-test, and training-consistency tests without AWS/Render access or a Docker daemon.
  - Ensure all tests pass, ask the user if questions arise.

- [x] 13. Add benchmark and infrastructure correctness properties
  - [ ] 13.1 Write Property 1: Canonical benchmark report round trip
    - Add one marked Hypothesis test in `tests/property/test_benchmark_report_properties.py` covering equality after extraction, mapping insertion-order determinism, complete metadata/stage fields, stage order, and finite digit preservation.
    - **Property 1: Canonical benchmark report round trip**
    - **Validates: Requirements 5.2, 5.3, 5.4, 5.6, 5.10, 5.11**
    - _Requirements: 5.2, 5.3, 5.4, 5.6, 5.10, 5.11, 10.2, 10.9_

  - [ ] 13.2 Write Property 2: Non-finite report measurements are unavailable
    - Extend the benchmark property module with one generated measurement-field test for absent, null, NaN, and both infinities while preserving unrelated finite values.
    - **Property 2: Non-finite report measurements are unavailable**
    - **Validates: Requirements 5.5, 5.10**
    - _Requirements: 5.5, 5.10, 10.2, 10.9_

  - [ ] 13.3 Write Property 3: Environment notes cannot alter report structure
    - Extend the benchmark property module with arbitrary Unicode and Markdown-sensitive notes, fixed heading/row/fence counts, and exact extraction of the original note.
    - **Property 3: Environment notes cannot alter report structure**
    - **Validates: Requirements 5.12**
    - _Requirements: 5.12, 10.2, 10.9_

  - [ ] 13.4 Write Property 4: Alarm-email validation matches the declared predicates
    - Add one generated test in `tests/property/test_infra_properties.py` that raises `ValueError` containing `alarm_email` exactly for the required whitespace, `@`, local-part, and post-`@` dot predicates and otherwise returns the input unchanged.
    - **Property 4: Alarm-email validation matches the declared predicates**
    - **Validates: Requirements 2.5**
    - _Requirements: 2.5, 10.2, 10.9_

- [ ] 14. Add validation and aggregation correctness properties
  - [ ] 14.1 Write Property 5: Event validation is total, exact, and idempotent
    - Add an independent JSON-value oracle in `tests/property/test_validation_properties.py` and require every generated input either to produce exact normalized output or raise only `ValueError`.
    - **Property 5: Event validation is total, exact, and idempotent**
    - **Validates: Requirements 11.1, 11.2, 11.3, 11.4, 11.5, 11.6**
    - _Requirements: 10.2, 10.9, 11.1, 11.2, 11.3, 11.4, 11.5, 11.6_

  - [ ] 14.2 Write Property 6: API and ingestion share the user-ID domain
    - Add one generated string test in `tests/property/test_api_properties.py` comparing `validate_user_id` with Prediction API acceptance and a backend query spy.
    - **Property 6: API and ingestion share the user-ID domain**
    - **Validates: Requirements 11.4, 11.8, 11.9**
    - _Requirements: 10.2, 10.9, 11.4, 11.8, 11.9_

  - [ ] 14.3 Write Property 7: Invalid training lines do not stop later lines
    - Extend the validation property module with generated source-ordered mixtures of blank, valid, malformed, over-nested, and schema-invalid JSONL lines.
    - **Property 7: Invalid training lines do not stop later lines**
    - **Validates: Requirements 11.7**
    - _Requirements: 10.2, 10.9, 11.7_

  - [ ] 14.4 Write Property 8: Bucket aggregation matches an independent ordered oracle
    - Add a generated ordered oracle in `tests/property/test_aggregation_properties.py` for keys, counters, sequence lists, maxima, unique maxima, and equal-time last-tie behavior.
    - **Property 8: Bucket aggregation matches an independent ordered oracle**
    - **Validates: Requirements 12.1, 12.2, 12.3, 12.4, 12.6, 12.7**
    - _Requirements: 10.2, 10.9, 12.1, 12.2, 12.3, 12.4, 12.6, 12.7_

  - [ ] 14.5 Write Property 9: Bucket aggregation preserves order-independent fields
    - Extend the aggregation property module with generated permutations and compare only guaranteed keys, counters, maxima, sequence sets, and unique-maximum type.
    - **Property 9: Bucket aggregation preserves order-independent fields**
    - **Validates: Requirements 12.5, 12.6**
    - _Requirements: 10.2, 10.9, 12.5, 12.6_

- [ ] 15. Add replay and poison-isolation correctness properties
  - [ ] 15.1 Write Property 10: Finite one-shard redelivery converges to distinct-event state
    - Add a bounded lowest-failure redelivery simulator in `tests/property/test_replay_properties.py` with batch sizes 1 through 100 and finite generated DynamoDB failure schedules.
    - **Property 10: Finite one-shard redelivery converges to distinct-event state**
    - **Validates: Requirements 13.1, 13.2, 13.3**
    - _Requirements: 10.2, 10.3, 10.4, 10.9, 13.1, 13.2, 13.3_

  - [ ] 15.2 Write Property 11: Immediate successful duplicate delivery is a no-op
    - Extend the replay property module to compare complete strict-fake snapshots after first and second successful delivery of each generated batch.
    - **Property 11: Immediate successful duplicate delivery is a no-op**
    - **Validates: Requirements 13.4**
    - _Requirements: 10.2, 10.3, 10.4, 10.9, 13.4_

  - [ ] 15.3 Write Property 12: Bucket failures select exact ordered identifiers
    - Extend the replay property module with generated failed-bucket subsets and an independent current-batch ordered/deduplicated identifier oracle.
    - **Property 12: Bucket failures select exact ordered identifiers**
    - **Validates: Requirements 13.5, 13.6**
    - _Requirements: 10.2, 10.3, 10.4, 10.9, 13.5, 13.6_

  - [x] 15.4 Write Property 13: Stream ingress enforces the processing-time boundary
    - Add generated processing times and valid timestamps in `tests/property/test_poison_properties.py`, including exact allowance, first disallowed second, processing-time milliseconds, and injected-clock assertions.
    - **Property 13: Stream ingress enforces the processing-time boundary**
    - **Validates: Requirements 14.1, 14.2, 14.3, 14.10**
    - _Requirements: 10.2, 10.9, 10.12, 14.1, 14.2, 14.3, 14.10_

  - [ ] 15.5 Write Property 14: Mixed poison batches isolate malformed records
    - Extend the poison property module with generated valid/poison mixtures and selected SQS send failures, asserting exact valid counts, envelope counts, and ordered failures.
    - **Property 14: Mixed poison batches isolate malformed records**
    - **Validates: Requirements 14.4, 14.5, 14.6, 14.17**
    - _Requirements: 10.2, 10.3, 10.4, 10.5, 10.9, 14.4, 14.5, 14.6, 14.17_

  - [ ] 15.6 Write Property 15: DLQ envelopes preserve bounded diagnostics without raw payloads
    - Extend the poison property module over arbitrary decoded/fallback diagnostics and assert preview prefix/equality, both preview caps, exact truncation, complete-input SHA-256, allowlisted fields, SQS characters, final byte cap, and no `raw_payload`.
    - **Property 15: DLQ envelopes preserve bounded diagnostics without raw payloads**
    - **Validates: Requirements 14.7, 14.8, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.20**
    - _Requirements: 10.2, 10.5, 10.9, 14.7, 14.8, 14.11, 14.12, 14.13, 14.14, 14.15, 14.16, 14.20_

  - [ ] 15.7 Write Property 16: Poison redelivery retains diagnostic identity
    - Extend the poison property module with positive delivery counts and selected failures, checking one captured envelope per success, no envelope per failed send, and stable sequence/digest identity.
    - **Property 16: Poison redelivery retains diagnostic identity**
    - **Validates: Requirements 14.18**
    - _Requirements: 10.2, 10.3, 10.5, 10.9, 14.18_

- [ ] 16. Add window, sequence, model, API, and launcher correctness properties
  - [ ] 16.1 Write Property 17: Fixed query boundaries select only the six active minute keys
    - Add a generated independent boundary oracle in `tests/property/test_feature_properties.py`, including future exclusion and explicit coverage of every second offset in a minute.
    - **Property 17: Fixed query boundaries select only the six active minute keys**
    - **Validates: Requirements 15.1, 15.2, 15.3, 15.4, 15.12, 15.13**
    - _Requirements: 10.2, 10.9, 15.1, 15.2, 15.3, 15.4, 15.12, 15.13_

  - [ ] 16.2 Write Property 18: Fixed-window features match the active-minute oracle
    - Extend the feature property module with generated bucket collections, arithmetic/empty-state/last-event oracles, permutations, and finite fixed-length model vectors.
    - **Property 18: Fixed-window features match the active-minute oracle**
    - **Validates: Requirements 15.5, 15.6, 15.7, 15.8, 15.9, 15.10, 15.11**
    - _Requirements: 10.2, 10.9, 15.5, 15.6, 15.7, 15.8, 15.9, 15.10, 15.11_

  - [ ] 16.3 Write Property 19: Event-time writes and visibility follow minute boundaries
    - Extend the feature property module with accepted late, out-of-order, and allowed-future events and assert event-time placement, maximum timestamp, query visibility transitions, and exact expiry.
    - **Property 19: Event-time writes and visibility follow minute boundaries**
    - **Validates: Requirements 15.16, 15.17, 15.18, 15.19, 15.21**
    - _Requirements: 10.2, 10.3, 10.4, 10.9, 10.12, 15.16, 15.17, 15.18, 15.19, 15.21_

  - [ ] 16.4 Write Property 20: Full-width sequence padding preserves numeric order
    - Add generated one-through-129-digit decimal pairs and invalid strings in `tests/property/test_sequence_properties.py`.
    - **Property 20: Full-width sequence padding preserves numeric order**
    - **Validates: Requirements 16.1, 16.2, 16.3, 16.4, 16.5**
    - _Requirements: 10.2, 10.9, 16.1, 16.2, 16.3, 16.4, 16.5_

  - [ ] 16.5 Write Property 21: Model scoring is bounded or rejects invalid numerics
    - Add independent linear-score and stable-sigmoid checks in `tests/property/test_model_properties.py` over finite vectors, finite arithmetic overflow, NaN scores, and non-finite inputs.
    - **Property 21: Model scoring is bounded or rejects invalid numerics**
    - **Validates: Requirements 17.1, 17.2, 17.3, 17.6**
    - _Requirements: 10.2, 10.9, 17.1, 17.2, 17.3, 17.6_

  - [ ] 16.6 Write Property 22: Accepted model artifacts round trip with metadata
    - Extend the model property module with generated accepted artifacts and generated removal/malformed/non-finite/serving-mismatch mutations.
    - **Property 22: Accepted model artifacts round trip with metadata**
    - **Validates: Requirements 17.4, 17.5, 18.9**
    - _Requirements: 10.2, 10.9, 17.4, 17.5, 18.9_

  - [ ] 16.7 Write Property 23: Unsupported lookbacks never query state
    - Extend `tests/property/test_api_properties.py` over every generated integer other than five and assert HTTP 422 with an untouched query spy.
    - **Property 23: Unsupported lookbacks never query state**
    - **Validates: Requirements 18.3**
    - _Requirements: 10.2, 10.9, 18.3_

  - [ ] 16.8 Write Property 24: Container port parsing is portable and single-worker
    - Add generated valid and invalid supplied ports in `tests/property/test_launcher_properties.py` with a mocked Uvicorn call.
    - **Property 24: Container port parsing is portable and single-worker**
    - **Validates: Requirements 19.7**
    - _Requirements: 10.2, 10.9, 19.7_

- [ ] 17. Add bounded local-state and strict-fake correctness properties
  - [ ] 17.1 Write Property 25: Demo seeding and reset establish exactly one seed state
    - Add generated valid mutation traces and reset times in `tests/property/test_demo_properties.py`, asserting startup idempotence, complete clearing, generation increment, and exact reseeding.
    - **Property 25: Demo seeding and reset establish exactly one seed state**
    - **Validates: Requirements 21.2, 21.3, 21.6**
    - _Requirements: 10.2, 10.9, 10.12, 21.2, 21.3, 21.6_

  - [ ] 17.2 Write Property 26: Local collections remain bounded with deterministic eviction
    - Extend the demo property module with generated bucket/archive/DLQ operations and clock advances, comparing expiration and eviction against an independent model.
    - **Property 26: Local collections remain bounded with deterministic eviction**
    - **Validates: Requirements 21.9, 21.10, 21.11**
    - _Requirements: 10.2, 10.9, 10.12, 21.9, 21.10, 21.11_

  - [x] 17.3 Write Property 27: The shared token bucket blocks before mutation
    - Extend the demo property module with generated routes, valid burst counts, and monotonic clock values; compare acceptance/retry delay/state snapshots with an independent token-bucket oracle.
    - **Property 27: The shared token bucket blocks before mutation**
    - **Validates: Requirements 21.13, 21.14**
    - _Requirements: 10.2, 10.9, 10.12, 21.13, 21.14_

  - [ ] 17.4 Write Property 28: Invalid demo bounds fail without state mutation
    - Extend the demo property module with out-of-range burst counts and invalid capacity/limiter settings, asserting 422 or sanitized startup failure and unchanged state.
    - **Property 28: Invalid demo bounds fail without state mutation**
    - **Validates: Requirements 21.12, 21.17**
    - _Requirements: 10.2, 10.9, 21.12, 21.17_

  - [x] 17.5 Write Property 29: The strict DynamoDB fake matches SDK numeric acceptance
    - Add generated numeric keys/expression values in `tests/property/test_fake_properties.py` and compare acceptance exactly with boto3 `TypeSerializer` before mutation.
    - **Property 29: The strict DynamoDB fake matches SDK numeric acceptance**
    - **Validates: Requirements 10.4**
    - _Requirements: 10.2, 10.4, 10.9_

  - [ ] 17.6 Write Property 30: The strict SQS fake enforces the declared message boundary
    - Extend the fake property module with generated bodies across UTF-8 length and allowed-character boundaries, asserting rejected values are never captured.
    - **Property 30: The strict SQS fake enforces the declared message boundary**
    - **Validates: Requirements 10.5**
    - _Requirements: 10.2, 10.5, 10.9_

- [ ] 18. Enforce complete property-suite metadata, isolation, and runtime contracts
  - Add a suite contract test that discovers exactly one marked test for each design Property 1 through 30, requires every docstring to name the property and validated acceptance criteria, and fails on missing imports, skips, or duplicates.
  - Verify active CI Hypothesis settings, strict-fake self-tests, no network/service configuration, injected-clock use for time-dependent properties, and a complete property-only subprocess runtime below 60 seconds.
  - _Requirements: 10.2, 10.3, 10.4, 10.5, 10.6, 10.7, 10.8, 10.9, 10.11, 10.12_

- [ ] 19. Add documentation integrity checks and update public runbooks
  - [ ] 19.1 Enforce canonical benchmark evidence and same-line measured claims
    - Create `tests/test_docs_consistency.py` to scan `README.md` and existing `notes/**/*.md`; when `RESULTS.md` exists, extract/re-render it after CRLF normalization and require each same-line-linked latency claim to equal a finite embedded millisecond measurement.
    - When `RESULTS.md` is absent, reject every numeric latency claim; add fixture tests with file, one-based line, and value diagnostics and keep the live scan fully offline.
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5_

  - [x] 19.2 Enforce accurate terminology, limitations, and publication boundaries
    - Add public-documentation tests for required product/store terms and limitations, forbidden ELT/production-grade/full-store/probability wording, payload preview/digest language, 14-day retention, TTL semantics, single-shard restrictions, no active Vercel target, and no premature account-specific Render URL.
    - Verify the dashboard and optional notes obey the same relevant wording, the Chinese README links to the actual guide path, and the public spec set is eligible for tracking.
    - _Requirements: 9.2, 9.3, 9.4, 9.5, 9.6, 9.7, 9.8, 9.9, 9.10, 9.11, 9.12, 9.13, 9.14, 9.15, 9.16, 9.17, 13.9, 13.10, 15.14, 15.15, 15.20, 16.6, 16.7, 18.8, 22.8, 22.9, 22.10_

  - [ ] 19.3 Rewrite README and existing notes to match verified behavior and manual boundaries
    - Update public documentation with the exact product/store terminology, synthetic uncalibrated score meaning, fixed approximate window and 59-second overcount, TTL cleanup role, bounded preview/digest DLQ with all poison categories and at-least-once deduplication, 129-width table recreation, single-shard limitation, Render ephemeral state, fake data, and separately hosted AWS-mode API.
    - Document constrained installation and the ordered authorized AWS runbook: optional alarm email deploy, SNS confirmation, outputs, model upload, same-region API, test notification, combined benchmark/report review, exact linked claims only, API stop, destroy confirmation, log cleanup, prerequisites, and billable resources.
    - Document the manual Render Blueprint/cold-start/route/reset/rate-limit acceptance flow and post-acceptance publication rule without adding a generated URL; state that only `scripts/load_test.py` may create `RESULTS.md` and do not create that file.
    - _Requirements: 6.3, 6.4, 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 7.7, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7, 9.8, 9.9, 9.11, 9.12, 9.13, 9.14, 9.15, 9.16, 13.9, 13.10, 15.14, 15.15, 15.20, 16.6, 16.7, 18.8, 21.4, 22.1, 22.2, 22.3, 22.4, 22.5, 22.6, 22.7, 22.8, 22.9, 22.10, 23.3_

- [ ] 20. Add quality configuration and CI gates after all code/tests exist
  - [ ] 20.1 Configure Ruff and first-party coverage, then satisfy both locally
    - Add Ruff and coverage configuration for `api`, `infra`, `lambda_fn`, `scripts`, `shared`, and tests with Python 3.11 syntax target and first-party line coverage reporting at an 80 percent minimum.
    - Resolve only actual lint findings and focused coverage gaps needed by the approved feature; add repository tests that verify source scope, threshold, commands, and the TestClient deprecation warning-as-error regression.
    - Run Ruff check and offline coverage commands without auto-fix, a watcher, service startup, or network access.
    - _Requirements: 23.5, 23.6, 23.7, 23.10_

  - [ ] 20.2 Build the fail-closed GitHub Actions quality topology
    - Update `.github/workflows/ci.yml` so Python 3.11 and 3.12 install with constraints and `pip check`, run the property suite under a 60-second timeout plus all non-property offline tests, combine coverage, and fail below 80 percent.
    - Add required Ruff, separate strict pip-audit, and one non-matrix build-only Docker job; do not start the image, a server, or a watcher, and do not allow failures to continue.
    - Add workflow structure tests for both interpreter legs, deterministic `CI=true`, isolated audit, no functional network use, one Docker build, and fail-closed required commands. The GitHub Actions build is the only automated image build required because the local Docker daemon is unavailable.
    - _Requirements: 10.6, 10.7, 10.8, 10.11, 23.3, 23.6, 23.7, 23.8, 23.9, 23.10, 23.11, 23.12, 23.13_

- [ ] 21. Finalize test-count documentation and run complete offline validation
  - [x] 21.1 Record the final collected test count only after every test file exists
    - Run `pytest --collect-only -q`, record its exact count in `README.md`, and list property-based tests among the test categories; add/enable the live assertion that the documented count matches collection.
    - Preserve the verified default-training sample counts/AUC and all no-`RESULTS.md`/no-Render-URL rules while editing the final README sentence.
    - _Requirements: 8.4, 9.1_

  - [x] 21.2 Run the complete offline acceptance suite and quality commands
    - Run the property-only timeout command, complementary non-property tests, complete pytest suite, deterministic training consistency, CDK synthesis tests, documentation scans, Ruff, coverage with the 80 percent threshold, and `pip check` without AWS/Render credentials or network calls.
    - Re-run collection and confirm the README count; verify no test or command created `RESULTS.md`. Validate Dockerfile and `render.yaml` statically only and report that the actual image build remains a GitHub Actions gate, not a locally passed check.
    - _Requirements: 1.4, 2.12, 3.1, 4.7, 5.11, 6.5, 8.5, 8.6, 8.7, 10.8, 10.11, 18.11, 19.10, 23.4, 23.5, 23.6, 23.7, 23.10, 23.12, 23.13_

  - [ ] 21.3 Check final repository status and public-spec tracking
    - Inspect `git status`/tracked-file output without discarding work and require `.kiro/specs/pipeline-hardening/.config.kiro`, `requirements.md`, `design.md`, and `tasks.md` to be tracked for submission.
    - Confirm no `RESULTS.md`, account-specific Render URL, personal email, credential, generated endpoint, or unintended source/config file entered the change set; report any manual-only pending item without simulating it.
    - _Requirements: 2.10, 9.17, 19.5, 22.9_

- [ ] 22. Final checkpoint - Ensure all offline checks pass
  - Ensure all tests pass, ask the user if questions arise.

## Manual Acceptance (Outside Autonomous Execution)

These account-side actions are intentionally excluded from autonomous execution and from the dependency graph.

### M1. Render deployment and cold-start acceptance

1. With explicit user authorization, connect the GitHub repository to Render, create/sync the root Blueprint, confirm the single service uses the Free plan, and deploy without adding secrets or a persistent data service.
2. Wait through a real cold start, then manually verify the root redirect, dashboard, liveness, readiness, fixed-window prediction, reset/reseed behavior, mutation rate limiting, and readable prediction while mutation traffic is blocked.
3. Record the generated Render URL only after every check passes. Treat the service as an ephemeral Local Mode fake-data demo; a later Always-On change alters only the plan.

_Manual requirements: 19.1–19.6, 22.1, 22.2, 22.3, 22.5, 22.6, 22.7, 22.9, 22.10._

### M2. GitHub and Devpost publication

1. After M1 passes and only with explicit authorization, replace the broken GitHub Homepage and Devpost Try It Out links with the accepted Render URL.
2. Label that URL as the ephemeral Local Mode demo, not the separately hosted AWS deployment.
3. In GitHub repository settings, require the stable CI statuses after the new workflow has passed on the hosted runner, including the Docker build that cannot be verified by the unavailable local daemon.

_Manual requirements: 22.4, 22.5, 22.8, 22.10, 23.11, 23.13._

### M3. Authorized AWS notification, benchmark, evidence, and teardown

1. With AWS CLI/CDK CLI, credentials, notification-email control, and cost approval, deploy the stack with optional `-c alarm_email=...`; confirm the SNS subscription, record outputs, recreate any pre-129-width feature table as documented, and upload the committed bundled model.
2. Start the AWS-mode API on an authorized host in the DynamoDB region, use `aws cloudwatch set-alarm-state` to confirm notification delivery, and run the combined DLQ verification plus ramp benchmark with an environment note and `--report RESULTS.md`.
3. Review the generated report, run offline consistency checks, and commit `RESULTS.md` with only exact same-line-linked documentation claims. Do not hand-edit the report.
4. Stop the API host, run `cdk destroy`, confirm the stack no longer exists in CloudFormation, remove confirmed leftover CloudWatch Logs groups, and review the listed billable resources.

_Manual requirements: 1.1, 2.2, 2.3, 4.1–4.9, 6.1–6.4, 7.1–7.7, 16.6, 16.7._

## Notes

- Every autonomous task is required; no test or implementation sub-task is optional for this deadline-critical feature.
- Property tasks follow the corresponding implementation and each design property has its own task.
- Functional validation remains offline. Only the isolated CI dependency audit may contact an advisory service.
- `RESULTS.md` may be produced only by Manual Acceptance M3 after an authorized real AWS run.
- The local Docker daemon is unavailable. Static container/Blueprint validation is local; the actual Docker build runs in GitHub Actions.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1.1"] },
    { "id": 1, "tasks": ["1.2", "1.3"] },
    { "id": 2, "tasks": ["2.1", "2.3"] },
    { "id": 3, "tasks": ["2.2", "2.4"] },
    { "id": 4, "tasks": ["3.1"] },
    { "id": 5, "tasks": ["3.2"] },
    { "id": 6, "tasks": ["3.3"] },
    { "id": 7, "tasks": ["4.1"] },
    { "id": 8, "tasks": ["4.2"] },
    { "id": 9, "tasks": ["5.1", "8.1", "9.1", "11.1"] },
    { "id": 10, "tasks": ["5.2", "8.2", "9.2", "11.2"] },
    { "id": 11, "tasks": ["5.3", "8.3", "10.1"] },
    { "id": 12, "tasks": ["6.1", "8.4", "10.2"] },
    { "id": 13, "tasks": ["6.2"] },
    { "id": 14, "tasks": ["7"] },
    { "id": 15, "tasks": ["12"] },
    { "id": 16, "tasks": ["13.1", "13.4", "14.1", "14.2", "14.4", "15.1", "15.4", "16.1", "16.4", "16.5", "16.8", "17.1", "17.5"] },
    { "id": 17, "tasks": ["13.2", "14.3", "14.5", "15.2", "15.5", "16.2", "16.6", "16.7", "17.2", "17.6"] },
    { "id": 18, "tasks": ["13.3", "15.3", "15.6", "16.3", "17.3"] },
    { "id": 19, "tasks": ["15.7", "17.4"] },
    { "id": 20, "tasks": ["18"] },
    { "id": 21, "tasks": ["19.1", "19.2"] },
    { "id": 22, "tasks": ["19.3"] },
    { "id": 23, "tasks": ["20.1"] },
    { "id": 24, "tasks": ["20.2"] },
    { "id": 25, "tasks": ["21.1"] },
    { "id": 26, "tasks": ["21.2"] },
    { "id": 27, "tasks": ["21.3"] },
    { "id": 28, "tasks": ["22"] }
  ]
}
```
