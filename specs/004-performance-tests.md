# Spec 004: Worker and admission performance tests

Status: **Draft — requirements proposed; implementation not yet authorized**

Project: `agentic-job-scheduler`
Date: 2026-12-01

Depends on: [Spec 002](002-kafka-job-scheduling.md),
[Spec 003](003-worker-runtime-correctness.md),
[Spec 006](006-http-admission-api.md),
[Spec 007](007-adaptive-external-service-pressure.md), and
[Spec 008](008-main-worker-initial-limit.md)

## 1. Purpose

Define repeatable performance tests for Kafka admission, worker execution,
backpressure, and retry isolation. The tests must produce evidence that can be
compared across code revisions without weakening the scheduling, ownership,
retry, or offset guarantees in Spec 002.

This spec distinguishes:

- a correctness test, which proves required behavior;
- a performance baseline, which records one controlled environment's result;
- a regression gate, which compares a new result with an approved baseline; and
- a demo, which illustrates behavior but is not a performance certification.

## 2. Scope and boundaries

### In scope

- Broker-backed, end-to-end load generation through direct Kafka and, where
  selected, the HTTP admission API.
- Main-worker throughput, handler latency, end-to-end latency, concurrency,
  consumer lag, and completed-prefix recovery.
- Processing-window saturation and bounded pause/resume behavior.
- Stable two-main-pod ownership and aggregate progress.
- Independent main/retry progress, retry rate limiting, and DLQ handoff load.
- Resource use and reproducibility metadata for the application, JVM, Kafka,
  and host or CI environment.
- Baseline capture, repeatable comparison, and explicit pass/fail evidence.

### Non-goals

- No claim of production capacity from a local single-broker Compose run.
- No global ordering, cross-topic exclusion, durable deduplication,
  exactly-once processing, or external-effect fencing.
- No performance target for an unavailable external database or third-party
  service.
- No delayed-job scheduling, scheduler-state storage, RocksDB index, EDR,
  PostgreSQL, Flyway, or Spec 001 behavior.
- No claim that an existing 1,200-record demo is a regression baseline.
- No automatic expansion of topic partitions, auto-commit, or synthetic offset
  completion to improve test results.

## 3. Test environment

Every result must identify:

- commit, branch, dirty-worktree state, and test command;
- UTC start/end time and run identifier;
- host CPU model/count, available memory, operating system, and container
  runtime version;
- JVM version and relevant JVM options;
- application artifact or image digest;
- Kafka image/version, broker count, replication factor, partitions, retention,
  and storage volume type;
- worker pod count, role, initial concurrency, adaptive bounds, processing
  window limits, handler timeout, and retry concurrency/rate;
- load shape, record count, payload size class, job-ID distribution, handler
  delay or controlled dependency profile, warm-up duration, and measurement
  duration.

The default local profile may use the repository's one-broker Docker Compose
environment. A production-like or CI gate must use a separately recorded
environment; results from different environments must not be compared as if
they were the same baseline.

The load generator must use acknowledged Kafka production. For HTTP scenarios it
must count only `202` acknowledgments that returned the expected `jobId` and
`executionId`. Producer acceptance is not handler completion.

## 4. Workloads

### P-ADMISSION: Kafka and HTTP admission

Submit valid jobs at a controlled rate through one selected transport. Measure:

- accepted requests or records per second;
- direct-Kafka producer acknowledgment latency;
- HTTP request latency and status-code distribution;
- rejection rate, in-flight admission requests, and Kafka publication failures;
- payload and HTTP error details only through bounded, sanitized counters.

The mixed-performance comparison may use alternating direct-Kafka and HTTP runs,
but must not combine their acceptance metrics into one throughput number.

For the backlog profile, stop the main workers, preload 20,000 records directly
to `jobs.main.v1`, then submit 20,000 additional requests through
`POST /v1/jobs`. The HTTP phase must use client IDs that remain stable in the
request and must start only after the direct-Kafka phase reports all 20,000
broker acknowledgments. The two main workers then start and the HTTP phase runs
while they drain the existing backlog. This measures HTTP admission under
concurrent worker consumption instead of treating the 40,000-record load as an
isolated admission burst.

Run three like-for-like samples at each of these offered rates:

| Planned target | Purpose |
| ---: | --- |
| 50 TPS | Conservative sustained admission below the measured local direct-Kafka rate |
| 100 TPS | Moderate load near the local direct-Kafka admission rate |
| 200 TPS | Upper planned step; still below the API's 1,000-publication in-flight default |

The 50/100/200 TPS plan is a controlled nine-run local test matrix, not a
production capacity estimate. Each run reports the offered target, achieved 202 TPS,
p50/p95/p99 broker-acknowledgment latency, maximum client in-flight requests,
and counts by HTTP outcome. A normal capacity run must produce 20,000 `202`
responses with zero `429`, `503`, timeout, or validation outcomes. A dedicated
overload profile may intentionally drive `429`; it must not be mixed into the
normal-capacity result or silently retried. Ambiguous `503` or client-timeout
outcomes are failed admission observations because an append may already have
reached Kafka.

### P-MAIN: Main-worker settlement

Publish a fixed run of jobs spread across all configured main-topic partitions.
Use unique job IDs with one handler invocation per job, plus a controlled handler
duration. Measure producer completion separately from handler completion and
require the main consumer group to reach lag zero within the run deadline.

The mandatory baseline shape is:

| Parameter | Baseline value |
| --- | --- |
| Main topic partitions | 12 |
| Main worker pods | 2 |
| Initial concurrency per pod | 1 |
| Retained-record limit per pod | 20 |
| Handler duration | 100 ms |
| Direct-Kafka preload | 20,000 records, workers stopped |
| HTTP backlog admission | 20,000 requests after direct preload, workers running |
| HTTP target rate | 50 TPS baseline; 100 and 200 TPS comparison runs |
| Total accepted jobs | 40,000 |
| Job-ID distribution | all 12 partitions, deterministic seed |

Implementation may add larger profiles after the mandatory shape is stable.
The worker-completion timer starts after the 20,000 direct-Kafka records are
acknowledged and the workers start. The 20,000 HTTP requests are then admitted
while processing is active. This tests HTTP throughput against an existing
Kafka backlog while keeping HTTP 202 acknowledgment distinct from worker
completion. Record:

- `directAdmissionMillis`: from the first direct-Kafka attempt to the final
  direct acknowledgment;
- `httpAdmissionMillis`: from the first HTTP request to the final HTTP `202`;
- `queueDrainMillis`: from main-worker startup through the observed terminal
  state of all 40,000 jobs and zero lag for `jobs.main.v1`; and
- `endToEndMillis`: from the first direct-Kafka production attempt through the
  same terminal condition.

The adaptive limiter may grow beyond the initial value when its existing policy
qualifies. The evidence must therefore report the initial limit of 1, each
adaptive decision, and the observed active-concurrency time series per pod.

### P-LANE: Same-job serialization and different-job progress

Use one profile with a hot job ID and another with independent job IDs. Prove:

- peak active executions for the hot job never exceeds one within one topic and
  one stable ownership period;
- independent IDs use available permits and continue progressing while a hot
  lane is held;
- the adaptive limit and process-wide active count are never exceeded.

This profile is not evidence of cross-topic exclusion. A main and retry
execution for the same job ID may overlap.

### P-BACKPRESSURE: Retained-window saturation

Pause or deliberately slow the Kafka commit-completion path while continuing
to deliver records. Exercise the retained-record and retained-byte high
watermarks. Verify:

- intake pauses at the configured bound, allowing only one documented fetch
  overshoot;
- retained records continue to drain and accounting remains bounded;
- intake resumes below the low watermark;
- no incomplete prefix is skipped to reduce lag;
- lag and oldest-unprocessed age increase visibly while capacity is unavailable.

### P-RETRY: Main/retry isolation and handoff

Submit a deterministic mixture of success, retry, and exhausted attempts. Use
separate main and retry workers. Verify:

- retry workers consume only `jobs.retry.v1`;
- main progress remains independent of a slowed retry consumer;
- retry starts obey the per-pod concurrency and token-bucket rate;
- acknowledged handoff completion precedes source completion;
- DLQ delivery counts match the configured exhausted cases;
- main and retry overlap for a job ID is allowed and does not invalidate the run.

### P-ADAPT: Adaptive limiter behavior under load

Drive controlled healthy, high-latency, transient-failure, external-pressure,
and recovery windows. Measure admission or handler starts before and after each
decision. Existing handlers must finish; only replacement starts are restricted.
This profile validates the performance cost and responsiveness of Spec 007, not
whether the external service can sustain the offered load.

## 5. Metrics and observations

The harness must capture timestamps from a monotonic clock for application-side
measurements and UTC wall-clock timestamps for artifact correlation.

### Required metrics

| Metric | Definition |
| --- | --- |
| offered rate | valid records or HTTP requests attempted per second |
| accepted throughput | acknowledged admissions per second |
| settlement throughput | handler successes plus acknowledged retry/DLQ handoffs per second |
| end-to-end latency | accepted admission timestamp to confirmed handler settlement |
| handler latency | actual handler invocation start to future settlement, p50/p95/p99/max |
| queue-wait latency | source retained/delivered timestamp to handler start, p50/p95/p99/max |
| active handlers | current and peak process-local starts for each worker |
| adaptive limit | before/after limit and decision reason per evaluation window |
| retained records/bytes | current, peak, pause, and resume values per process |
| consumer lag | per-topic/partition and maximum lag at steady load and completion |
| commits | completed-prefix commit count and observed commit failures |
| retry/DLQ outcomes | handoff attempts, acknowledgments, DLQ records, and confirmed duplicates |
| admission outcomes | accepted, invalid, overloaded, and Kafka-unavailable counts |
| resources | per-process CPU, resident memory, GC pause, event-loop lag, Kafka client memory where available |

Histograms must be bounded. High-cardinality labels such as `jobId`,
`executionId`, source offset, URL, payload, and raw exception text are
prohibited. Per-record identifiers may appear in a sanitized evidence stream or
controlled test log, not in metric labels.

## 6. Repeatability and measurement rules

1. Use a fresh run identifier and deterministic pseudo-random seed.
2. Recreate the benchmark workload and consumer groups, or record and use an
   explicit retained-data baseline. A group must not begin from unrelated
   historical offsets unless the run intentionally tests replay.
3. Warm up the runtime until the workers own their expected partitions and the
   load generator has completed an unmeasured warm-up.
4. Run each comparison profile at least three times. Report each sample and the
   median; do not retain only the best run.
5. Do not count startup, image build, topic creation, or warm-up in measured
   throughput unless that overhead is the scenario under test.
6. Keep a stable load shape for comparison. Changing concurrency, partitions,
   record size, handler duration, broker count, or adaptive policy creates a
   different baseline.
7. State the accepted tolerance for duplicate handler execution. At-least-once
   delivery may produce duplicates after crashes or ambiguous outcomes; a
   performance run must report them rather than silently filtering them from
   the result.
8. Stop only after a deadline or after every expected source has reached an
   observable terminal state and all relevant consumer-group lag is zero.
9. Never mark missing observations as zero. A failed or incomplete measurement
   is a failed run and must record which deadline or sample is missing.

## 7. Regression thresholds

The first accepted run for a named environment and profile establishes the
baseline; a single unreviewed run must not establish it. Store baseline metadata
and raw evidence with the benchmark report.

After the baseline is approved:

| Regression signal | Gate |
| --- | --- |
| settlement throughput median | no more than 10% below baseline |
| end-to-end or handler p95 latency | no more than 20% above baseline |
| p99 latency | no more than 25% above baseline |
| resident memory at equivalent settled load | no more than 15% above baseline |
| required outcomes | exactly zero missing or incorrect terminal states |
| duplicate handling | must be reported; no unexplained increase is accepted |

Regression gates compare like-for-like runs. A threshold breach requires a
reviewed re-baselining record or a code correction; rerunning until the gate
passes is not acceptable evidence by itself.

The mandatory 20,000-direct plus 20,000-HTTP main profile has these absolute
correctness gates:

- workers start after the direct preload and before the first HTTP request;
- all 20,000 direct-Kafka acknowledgments and 20,000 HTTP `202` responses have
  one expected terminal outcome;
- achieved HTTP 202 TPS is reported, with p50/p95/p99 acknowledgment latency
  and maximum client in-flight requests;
- the normal capacity run has zero HTTP `429`, `503`, timeout, validation, or
  inconsistent-response outcomes;
- all 12 partitions become observable in the run;
- main consumer-group lag reaches zero before a configured, recorded test
  deadline; the observed `queueDrainMillis` and `endToEndMillis` are results, not
  fixed pass criteria;
- each main pod starts with concurrency 1 and never exceeds the adaptive limit
  for its current window;
- peak active handlers per pod never exceeds its configured process limit;
- with 100 ms handler delay and at least two independent runnable partitions,
  peak aggregate active handlers is at least two;
- retained records and bytes never exceed their configured bounds plus the one
  documented fetch overshoot.

Absolute throughput targets beyond the approved baseline are intentionally not
portable between the local Compose environment and CI or production-like hosts.

## 8. Acceptance criteria

| ID | Requirement | Acceptance evidence |
| --- | --- | --- |
| P01 | Performance runs are reproducible and attributable. | An evidence report contains the commit, worktree state, command, environment inventory, configuration, seed, run ID, timestamps, and raw result locations. A second operator can identify every difference affecting comparison. |
| P02 | Direct-Kafka and HTTP admission are measured separately. | The 20,000-record direct preload completes, workers start, and then HTTP admission begins. Three independent samples at each 50, 100, and 200 TPS target report offered and achieved 202 TPS, acknowledgment latency, maximum in-flight requests, and outcome counts without conflating admission with handler settlement. Each completed capacity sample has exactly 20,000 `202` responses and zero `429`/`503`/timeout outcomes. |
| P03 | The mandatory main profile reaches a correct terminal state. | The 12-partition, two-pod profile queues 20,000 direct records, starts workers, admits another 20,000 records through HTTP while workers run, records 40,000 expected terminal outcomes, reaches zero final lag, starts each worker at concurrency 1 with a retained-record limit of 20, avoids process concurrency violations, and measures direct admission, HTTP admission, queue-drain, and end-to-end durations. |
| P04 | Different IDs run concurrently without breaking same-job sequencing. | Controlled workload evidence proves peak independent concurrency above one while the same job ID has at most one active execution in a stable single topic/ownership period. |
| P05 | Processing-window backpressure is bounded. | Saturation evidence shows pause at the configured high watermark, continued draining, at most the documented fetch overshoot, and resume below the low watermark without a skipped source offset. |
| P06 | Main and retry workers remain performance-independent. | A retry backlog or one-retry-per-second rate limit cannot pause main-topic handler starts when main capacity exists; retry and main metrics identify distinct topics, limits, and lag. |
| P07 | Retry and DLQ handoffs remain correct under load. | For a deterministic mixed-failure run, published handoffs and DLQ terminal records reconcile with handler outcomes, and source completion is never observed before handoff acknowledgment. |
| P08 | Adaptive reductions are bounded and observable under load. | Load-controlled pressure lowers the limit by at most one decision per window, never starts replacements above the lowered limit, and emits enough decision telemetry to explain throughput changes. |
| P09 | Baselines use multiple samples and detect regressions. | Three or more samples, each individual result, and their median are stored; a seeded fixture demonstrates a breach of the throughput, latency, or memory gate. |
| P10 | Measurements remain bounded and sanitized. | Repeated load does not grow histogram, sample, or label cardinality without bound. Metrics/log assertions find no payload, URL, credential, raw exception, `jobId`, or `executionId`. |
| P11 | Replays and duplicates are visible, not hidden. | Crash/rebalance or ambiguous-handoff runs report replayed physical handler invocations and duplicate handoffs separately from accepted logical jobs without claiming exactly-once behavior. |
| P12 | Performance evidence is not confused with a correctness suite. | `mvn test`, `mvn package`, the broker-backed performance command, and the environment preflight are reported independently, including failures or skipped checks. |

## 9. Verification and evidence

Implementation should add a dedicated performance harness or Maven profile
separate from the normal unit suite. The harness must fail on missing required
observations, use Testcontainers or an explicitly provisioned Kafka cluster, and
write machine-readable results plus a short human-readable summary.

Minimum stored evidence for each approved baseline:

- raw load-generator output;
- worker and broker logs with run identifier;
- consumer-group descriptions before, during, and after the run;
- metrics snapshots or time-series export;
- resource samples;
- configuration/environment manifest;
- summary with pass/fail status for every applicable P ID.

Do not report `mvn verify` as performance coverage unless the performance
profile or harness was actually invoked. Run `mvn test` for unit correctness and
`mvn package` for the library artifact independently. Docker/Kafka availability,
an executed check, a skipped check, and a passing check must remain distinct.

## 10. Implementation decisions intentionally deferred

- Selection of the benchmark framework and histogram implementation.
- Whether broker-backed performance runs are Testcontainers-only, Compose-only,
  or support both, provided one shared result format is used.
- Production-like CI hardware and the identity of the approved baseline host.
- Larger record counts, payload-size classes, replication topologies, and
  20-pod/40-partition scale profiles. These require a separately reviewed
  environment and resource budget.
- Resource-specific service-level objectives for REST or database dependencies.
- Whether sustained performance campaigns become blocking release gates or
  scheduled diagnostics; correctness violations remain blocking in either case.
