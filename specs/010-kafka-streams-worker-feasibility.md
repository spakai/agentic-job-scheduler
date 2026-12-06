# Spec 010: Kafka Streams worker feasibility

Status: **Feasibility decision complete; no-go for a drop-in full replacement**

Project: `agentic-job-scheduler`  
Date: 2026-12-06

Depends on: [Spec 002](002-kafka-job-scheduling.md),
[Spec 003](003-worker-runtime-correctness.md)  
Does not supersede Spec 002.

## 1. Purpose and decision

Evaluate whether Kafka Streams can replace the complete main/retry worker
mechanism while preserving Spec 002. The evaluation covers consumption,
asynchronous execution, completion and commit behavior, retry/DLQ handoff,
rebalance, shutdown, concurrency, rate limiting, backpressure, and cancellation.

This spec is a feasibility boundary, not authorization for production
migration. The current Vert.x/Kafka worker remains the production implementation.

**Decision: no-go for a drop-in full replacement.** Synchronous Streams
processing serializes a partition, preventing different job IDs in that
partition from executing concurrently and violating Spec 002 B04. Returning
from a processor while external work continues allows the Streams consumer to
commit the source offset before handler settlement, violating B05 and B19.

Preserving B04 together with completed-handler source progress requires an
explicit durable completion protocol. A state store or changelog topic would be
a scheduling-state design with restore, rebalance, and crash semantics, not a
transparent Kafka Streams substitution. Such a design requires a separate
architecture decision and a Spec 002 amendment.

## 2. Scope

### In scope

- Full replacement of main-topic and retry-topic consumers.
- Per-job sequencing and different-job concurrency.
- Safe-prefix completion and partition offset progress.
- Retry and DLQ publication before source completion.
- Rebalance generation invalidation and stale callback handling.
- Process-wide main concurrency, retry concurrency, and retry rate limits.
- Processing-window count/byte bounds and intake pause/resume.
- Handler timeout, cancellation acknowledgment, and stuck-handler behavior.
- Crash/replay behavior and main/retry overlap for the same `jobId`.
- Operational effects of Streams tasks, state restoration, internal topics, and
  application lifecycle.

Evaluate these candidates:

1. synchronous Processor API execution;
2. asynchronous Processor API execution with explicit completion state;
3. a hybrid in which Streams performs stateless routing and the current worker
   retains external execution and completion ownership.

Only candidates 1 and 2 are full-replacement candidates. A hybrid must not be
reported as a full replacement.

### Non-goals

- No production cutover or deletion of the current worker.
- No PostgreSQL, Flyway, historical REST API, delayed jobs, scheduling-state
  topic, or timer index.
- No global ordering, durable deduplication, external-effect fencing, or global
  per-job exclusion.
- No RocksDB store, changelog topic, or state restoration service without a
  separate approved architecture revision.
- No claim that Kafka transactions or target-side idempotency make an external
  side effect exactly once.
- No performance conclusion based only on a synthetic topology benchmark.

## 3. Invariants that a replacement must preserve

### KS01: stable-owner job exclusion

Two records for the same `jobId` in one topic must execute sequentially under
stable ownership. A replacement must not release that gate before handler
success or broker-acknowledged retry/DLQ handoff.

### KS02: same-partition independent concurrency

Different `jobId` values may execute concurrently even when their records share
one Kafka partition. A blocked handler must not serialize unrelated jobs
indefinitely.

### KS03: completed-prefix commits

A source partition offset may advance only through a contiguous completed
prefix of delivered records. Completion means:

- the handler succeeded; or
- the retry publication was broker-acknowledged; or
- the DLQ publication was broker-acknowledged.

Later successful records may not move the commit frontier past an earlier
unfinished record.

### KS04: handoff before completion

A handler failure must decrement `remainingAttempts` once and publish to
`jobs.retry.v1` while positive or `jobs.dlq.v1` when exhausted. The source is
complete only after Kafka acknowledges that publication. A send failure must
retry the identical handoff without rerunning the handler.

### KS05: at-least-once crash boundary

A crash after handler success or handoff acknowledgment but before source
commit may replay the source. Replay and duplicate handoffs are permitted.
Exactly-once external effects and durable deduplication are not promised.

### KS06: assignment generation safety

Revocation must stop new dispatch for revoked partitions and invalidate stale
callbacks and commits. An old worker's already-started external operation may
still race ownership loss; this is not fencing.

### KS07: independent main and retry ownership

Main and retry consumers retain separate consumer identities and may execute
the same `jobId` concurrently. A retry does not keep the main-topic gate locked,
and matching partition numbers do not imply shared ownership.

### KS08: bounded incomplete work

Fetched but incomplete work remains bounded by configured record and byte
limits. Intake must pause without dropping work, and broker/commit failures must
retain bounded results for retry.

### KS09: cancellation settlement

A timeout requests handler cancellation. The handler future settles only after
its operation and side effects have stopped. If cancellation cannot be
confirmed, the execution gate and source completion remain pending.

## 4. Candidate requirements

### 4.1 Synchronous Streams processing

The processor must call and settle the existing handler before returning from
`process()`. It may use the ordinary Streams task thread only if:

- a blocked record permits unrelated IDs on the same partition to continue;
- all timeout and cancellation semantics remain observable;
- retry/DLQ send acknowledgment completes before the processor returns;
- the stream thread remains within Kafka liveness and assignment constraints.

The B04 condition is a hard gate. If one blocked different-job record prevents
the next different job in the same partition from starting, the candidate is
not Spec 002-compatible.

### 4.2 Asynchronous Streams processing

The processor may launch work and return, but only if a separate completion
protocol proves that Streams cannot commit past any unsettled record. That
protocol must define:

- where pending and completed-record state is stored;
- how a safe completed prefix is calculated across source partitions;
- how completion callbacks are serialized with task ownership;
- how shutdown and rebalance drain or invalidate outstanding work;
- how task reassignment and application restart restore pending work;
- how state-store/changelog restoration interacts with external operations;
- how bounded record and byte limits are enforced;
- how stuck handlers remain observable and incomplete;
- how retry and DLQ publication acknowledgment changes completion.

A process-local pending map is insufficient unless all crash and rebalance
replay boundaries are preserved without losing or falsely completing work.
Using a durable store requires an explicit decision that scheduler completion
state is now part of the architecture.

### 4.3 Hybrid routing

Kafka Streams may transform, validate, or route records only if the current
worker still owns all external execution and source completion. Such a design
must identify an additional topic and offset boundary and prove it does not
introduce a loss or duplicate-delivery ambiguity.

A hybrid result is evidence for topology simplification, not evidence that
Streams replaced the worker mechanism.

## 5. Delivery and transaction boundary

Kafka exactly-once processing may cover Streams-produced Kafka records and
source offsets for a transactional topology. It does not atomically fence
external handler effects.

A future proposal must separately state:

- which source, retry, DLQ, state changelog, and offset writes are in one Kafka
  transaction;
- whether external work occurs before or after that transaction;
- how a crash at every boundary replays or duplicates work;
- what target-side idempotency key protects handler effects.

No proposal may derive an exactly-once external-effect claim from
`exactly_once_v2` or an equivalent Streams processing guarantee.

## 6. Acceptance gates

| ID | Required evidence | Spec 002 boundary |
| --- | --- | --- |
| KS10 | Valid/invalid main and retry envelopes retain bounded validation and routing behavior | B01, B17 |
| KS11 | One job starts without a delayed-time eligibility check | B02 |
| KS12 | Same `jobId` is sequential under stable ownership | B03 |
| KS13 | Different IDs start concurrently on the same partition | B04 |
| KS14 | A later completion cannot commit past an earlier incomplete delivery | B05, B15 |
| KS15 | Retry/DLQ is acknowledged before source completion; a failed send does not rerun the handler | B06-B08, B16 |
| KS16 | Retry rate/concurrency and attempt decrement are preserved | B07 |
| KS17 | Replay after success or acknowledged handoff is permitted and visible | B09, B10 |
| KS18 | Revocation blocks new starts and stale callbacks cannot commit | B11 |
| KS19 | Main and retry ownership can overlap for one `jobId` | B12 |
| KS20 | Adaptive main limits and bounded retained records/bytes remain effective | B13, B14 |
| KS21 | Broker outage and restart preserve replayable work within retention | B18 |
| KS22 | Unconfirmed cancellation retains the gate and source record | B19 |
| KS23 | Separate main/retry deployments, lag, DLQ, and replay remain observable | B20 |

KS13, KS14, KS18, KS19, and KS22 are immediate no-go gates for a full replacement.
No other benefit, including reduced consumer code, overrides a failed hard gate.

## 7. Required crash and rebalance experiments

Use real Kafka for the following boundaries:

- process death after handler success but before source commit;
- process death after retry/DLQ acknowledgment but before source commit;
- retry/DLQ send failure followed by acknowledgment;
- out-of-order handler completion in one partition;
- independent partition progress with an offset gap;
- partition revocation with queued, running, and settled records;
- stale callback arrival after a replacement assignment exists;
- unconfirmed handler cancellation;
- application restart and, if applicable, state-store restoration;
- broker pause and restart with handler completion pending;
- scaling main and retry applications independently.

`TopologyTestDriver` may verify deterministic topology transformations. It does
not replace broker-backed evidence for offsets, consumer-group assignment,
rebalances, crash replay, or application restart.

## 8. Operations and resource accounting

Any candidate must report:

- Streams application and thread count per main/retry role;
- task assignment and partition ownership;
- source, retry, DLQ, changelog, repartition, and internal topics;
- RocksDB or other local disk usage and restore time;
- memory retained by pending handlers and completion state;
- backlog lag, oldest-record age, active handlers, and completion-frontier
  distance;
- state-restoration, rebalance, commit, handoff, cancellation, and stuck-task
  metrics;
- shutdown drain behavior and rollback path.

High-cardinality metric labels must remain limited to structured logs.

## 9. Validation

Run:

- `mvn test` for the unit suite;
- `mvn package` for the artifact;
- `mvn verify` with Docker for real Kafka integration cases;
- focused Testcontainers tests for any Streams candidate;
- `git diff --check` for reviewable changes.

Record unavailable Docker, skipped integration tests, API uncertainty, and
unrun comparisons separately. A successful build without broker-backed evidence
is not acceptance for offset or rebalance behavior.

## 10. Observed feasibility evidence

The KS01 probe used Kafka 4.2.0 and real Testcontainers Kafka. It remained
isolated from `WorkerRuntime`.

The synchronous candidate held the first handler open and sent a second
different job on the same partition. The second job did not start until the
first handler settled. This demonstrates the B04 failure directly.

The immediate-return asynchronous candidate kept its handler incomplete while
the Streams consumer committed the source offset. This demonstrates that a
normal processor callback cannot serve as an external-work completion boundary
without a separate mechanism.

Focused verification passed:

```text
mvn -q -Dit.test=KafkaStreamsWorkerProbeIT verify
Tests run: 2, Failures: 0, Errors: 0, Skipped: 0
```

The result is not a claim that asynchronous work is inherently impossible. It
is evidence that a full replacement would need a new durable completion and
safe-prefix protocol, creating a material state architecture outside current
Spec 002.

## 11. Decision and follow-up

Keep the Vert.x/Kafka worker. Retain the feasibility probe and task record as
review evidence. A stateless Streams routing idea may be considered separately
as a hybrid, but it does not replace the execution worker.

Any proposal to continue with full Streams adoption must first define and obtain
approval for:

- durable pending/completed state;
- changelog and restoration behavior;
- the source-completion and external-effect crash model;
- changes to Spec 002's no-state-store boundary;
- ownership, rebalance, timeout, and bounded-work behavior;
- a staged rollback and operational plan.

Implementation task record: [KS01](../docs/tasks/KS01-kafka-streams-feasibility.md).
