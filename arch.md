# Architecture documentation (arc42)

Snapshot: 2026-12-03, HTTP admission API implemented for [Spec 006](specs/006-http-admission-api.md);
the optional combined/split Helm topology is specified by [Spec 009](specs/009-helm-kubernetes-deployment.md);
H03–H06 runtime hardening and consumer/execution verticle separation remain
implemented (see the consumer worker verticles task record).
[Spec 007](specs/007-adaptive-external-service-pressure.md) defines the
adaptive-limiter extension for typed REST/database `503`, unavailable, and
timeout signals. Its core signal, limiter, worker, configuration, and metrics
path is implemented and verified on the Spec 007 branch; production client
adapters remain caller-owned integration work.
[Spec 002](specs/002-kafka-job-scheduling.md) remains the requirements and
architecture authority; Spec 007 is a draft extension with implementation in
progress. This document follows the [arc42](https://arc42.org) template and
records decisions as ADRs (section 9).
[Spec 001](specs/001-job-lifecycle.md) is historical.

---

## 1. Introduction and goals

### 1.1 Requirements overview

Clients publish jobs to Kafka directly or submit the same canonical envelope
through the HTTP admission role. Vert.x workers consume them as soon as records,
worker capacity, and the adaptive limiter allow. Each handler failure decrements
`remainingAttempts` once. A positive budget goes to a retry topic consumed by
separate, slower retry workers; zero goes to a dead-letter queue (DLQ). Kafka records and consumer
offsets are the only durable backlog.

The HTTP role is admission-only and publishes to Kafka; it has no job status,
query, or execution endpoint. There is no PostgreSQL, Flyway, delayed-job timer,
scheduling state topic, or RocksDB index. EDR is deferred. The runtime hardening closes
H03–H06: enforce the process-wide active-handler limit, allocate replacement
capacity only to runnable job-lane heads, refuse mismatched topic counts, and
preserve correct new-group versus invalid-offset startup semantics.
Spec 007 refines the main-limiter behavior so an explicitly classified
external dependency pressure signal can lower capacity without waiting for the
ordinary sample floor, then recover conservatively after healthy windows.

### 1.2 Quality goals

| Priority | Goal | Meaning here |
| --- | --- | --- |
| 1 | No lost work | Commit only completed record prefixes; retry/DLQ handoff acknowledged before the source completes |
| 2 | Per-job exclusion | One execution per jobId at a time within a topic under stable ownership; different IDs run concurrently |
| 3 | Bounded resources | Retained records/bytes and handler concurrency are capped; intake pauses instead of growing memory |
| 4 | Operational independence | HTTP admission, main workers, and retry workers scale, fail, and are capacity-limited independently |
| 5 | Runtime safety | Admission, fairness, and startup checks fail visibly on invalid partition or offset state rather than silently proceeding |
| 6 | Explainable behavior | Invariants are tested at crash/commit boundaries with recorded evidence |

### 1.3 Stakeholders

| Role | Expectation |
| --- | --- |
| Job clients | Publish to Kafka or POST the HTTP admission contract; handle ambiguous duplicate outcomes |
| Handler authors | Implement replay-safe, concurrency-tolerant handlers using `(jobId, executionId)` as idempotency key |
| Operators | Scale roles, monitor lag/oldest-unprocessed age, inspect the DLQ |
| Maintainers/reviewers | Traceable B01–B20 and proposed A01–A13 acceptance IDs, with evidence separated by increment |

---

## 2. Constraints

| Constraint | Source |
| --- | --- |
| Java 21, Maven, Vert.x, JUnit 5, Testcontainers, Docker Compose | Spec 002 §1 |
| Kafka provides durability; no database or state store | Spec 002 §1 |
| Fixed topic partition counts (default 12/12/3) | Spec 002 §3 |
| Client records ≤ 256 KiB; internal records reserve ≥ 512 KiB | Spec 002 §4 |
| HTTP clients interact with a separate admission process; no worker co-location | Spec 006 §3 |
| Kafka-acknowledged `202` means admission, not execution completion | Spec 006 §4 |
| Helm split mode is the default; combined mode uses separate HTTP and worker containers in one pod | Spec 009 §§1, 3 |
| REST/DB pressure must be a typed adapter outcome, not inferred from exception text | Spec 007 §§3, 8 |
| External pressure is process-local and affects main-worker starts only; retry policy remains independent | Spec 007 §§2, 4 |
| Never block the event loop; never share a native Kafka consumer across threads | Spec 002 §2 |

---

## 3. Context and scope

### 3.1 Business context

```text
 Direct client ──publish (key = jobId)──┐
                                        ├──> jobs.main.v1 ──> Main workers ──> Job handler
 HTTP client ──POST /v1/jobs──> HTTP API ─┘
                                                            │ retryable failure
                                                            ▼
                                       jobs.retry.v1 ──> Retry workers ──> Job handler
                                                            │ budget exhausted
                                                            ▼
                                       jobs.dlq.v1  <── (also: invalid input)  ──> Operator
```

### 3.2 Technical context

| Neighbor | Interface | Notes |
| --- | --- | --- |
| Kafka broker | Kafka protocol; idempotent producer (`acks=all`), manual-commit consumers | Local Compose: single KRaft broker, RF 1, persistent volume. Deployment baseline: 3 brokers, RF 3, min ISR 2 |
| Job handler | `JobHandler` future-returning SPI | Demo handler only; completes only after work has stopped |
| External REST services and databases | Handler-owned clients/adapters | Report reviewed typed unavailable/timeout pressure to the main limiter under Spec 007; they are not scheduler state stores |
| HTTP admission | `POST /v1/jobs`; health and metrics endpoints | Separate process/JVM, one HTTP verticle and one Kafka producer |
| Docker/Compose | `compose.yaml`, `Dockerfile` | Roles `http-api`, main/retry workers, tool profile `sample-producer` |
| Helm/Kubernetes | `deploymentMode=split|combined` | Same image and entry points; optional two-container combined pod, independent retry Deployment |

Out of scope: job-status APIs, databases, TLS/authentication implementation,
and external-effect fencing.

---

## 4. Solution strategy

| Goal | Approach | ADR |
| --- | --- | --- |
| No lost work | Kafka as backlog; explicit safe-prefix commits; acknowledged handoffs | 1, 4, 5 |
| Immediate start | Run queue heads as soon as capacity exists; no eligibility timestamps | 2 |
| Per-job exclusion | Keyed partitioning plus per-jobId FIFO gates in the owning verticle | 3 |
| Retry isolation | Separate topic, group, and worker deployment | 6, 7 |
| Bounded resources | Processing window with pause/resume; adaptive main limiter; retry token bucket | 8, 9 |
| Downstream protection | Typed REST/DB unavailable and timeout pressure; bounded decrease and conservative recovery (proposed) | 9 |
| Safe input | Validate raw bytes before dispatch; bounded DLQ samples | 10 |
| HTTP compatibility | Separate nonblocking admission process; broker acknowledgment before `202` | 11 |

---

## 5. Building block view

### 5.1 Level 1: components

| Increment | Component | Responsibility | Executed test cases |
| --- | --- | --- | ---: |
| L01 | `EnvelopeValidator` | Validate raw main/retry envelopes and preserve invocation identity | 77 |
| L02 | `OffsetCommitTracker` | Propose commits only for completed delivered prefixes | 17 |
| L03 | `ImmediateJobDispatcher` | Start eligible queue heads; serialize each jobId within its topic | 14 |
| L04 | `FailureClassifier` + `AdaptiveLimiter` | Route positive vs exhausted remaining-attempt budgets; main-worker backpressure policy | focused unit coverage |
| L05 | `ImmediateJobDispatcher.revokeOwnership()` | Stop admission/dispatch and ignore stale local callbacks for a revoked owner | 3 |
| H03-H04 | `KafkaWorker` capacity redistribution + runnable-head fairness | Enforce the process-wide handler cap and allocate replacement capacity only where runnable job-lane heads exist | dispatcher + runtime assertions |
| H05-H06 | `TopicProvisioner` and `KafkaWorker` startup policy | Refuse mismatched topic counts and preserve correct offset behavior for new vs. established groups | startup safety checks |
| L06 | `ProcessingWindow`, `ProcessingWindowKafkaController`, `KafkaWorker` runtime | Bound intake, run main/retry roles, publish acknowledged handoffs, commit safe offsets | 5 window unit + 19 dispatcher + 5 limiter + 2 Kafka integration |
| Consumer/execution separation | `WorkerRuntime`, `ConsumerVerticle`, `ExecutionVerticlePool` | Keep Kafka ownership and settlement in one consumer verticle; dispatch nonblocking handler calls to separate execution contexts | 3 pool unit + 6 focused Kafka cases |
| HTTP admission | `HttpAdmissionVerticle`, `KafkaJobPublisher`, `AdmissionLimiter` | Strictly map HTTP requests to canonical main records and return `202` only after broker acknowledgment | focused contract + broker integration tests |
| Spec 007 | external-pressure adapter + bounded adaptive signal path | Classify registered REST/DB `503`/unavailable/timeout outcomes without string matching; latch pressure for the main limiter | focused unit and full broker verification; final log-capture sanitation pending |

These are executed cases, including parameterized inputs. L03 tests run real
Vert.x event loops with controlled handler futures; crash/replay tests use a
simulated broker store. The two L06 integration tests use a real Kafka broker
and do not constitute the full B14–B20 suite. Evidence:
[L01](docs/tasks/L01-envelope-validation.md),
[L02](docs/tasks/L02-completion-offsets.md),
[L03](docs/tasks/L03-immediate-processing.md),
[L04](docs/tasks/L04-retry-dlq-limiter.md),
[L05](docs/tasks/L05-replay-rebalances.md), and
[L06](docs/tasks/L06-backpressure-recovery.md). The consumer/execution
separation design and focused validation are recorded in the
[consumer worker verticles task](docs/tasks/consumer-worker-verticles.md).
On commit `b8b93ad`, `mvn -B -ntp verify` passed with 135 unit tests and 24
Kafka integration tests; reports are in `target/surefire-reports/` and
`target/failsafe-reports/`.

Runtime classes (`runtime/`): `WorkerMain` (one role per process), `WorkerRuntime`
(deployment and drain lifecycle), `ConsumerVerticle` (one Kafka owner per process),
`ExecutionVerticlePool` (nonblocking handler contexts), `KafkaWorker`
(consumer group member and partition state), `WorkerConfig`/`WorkerRole`, `TopicProvisioner`,
`JobRecordEncoder`, `DemoJobHandler`, `SampleProducerMain`.

HTTP admission classes (`admission/`) are a separate runtime:
`HttpApiMain`, `HttpApiRuntime`, `HttpAdmissionVerticle`, `HttpApiConfig`,
`AdmissionRequestDecoder`, `AdmissionEnvelopeMapper`, `KafkaJobPublisher`,
`AdmissionLimiter`, `KafkaReadinessProbe`, and `AdmissionMetrics`.

### 5.3 HTTP admission verticle and process boundary

Each HTTP API pod runs one JVM, one Vert.x instance, one
`HttpAdmissionVerticle`, one bounded Kafka producer, and no consumer group
member. The verticle owns the HTTP server, routes, request admission counters,
producer callbacks, and permit release on its event-loop context. It does not
instantiate a job handler and does not own Kafka consumer offsets.

“One verticle” is a logical ownership boundary, not one dedicated operating
system thread per request. Vert.x schedules asynchronous callbacks on an event
loop; many requests may be in flight without blocking a thread for each one.
JSON mapping and validation are bounded to the 256 KiB request/envelope limit.
The producer send remains asynchronous.

```text
+---------------- HTTP API process/JVM ----------------+
| one Vert.x instance                                  |
|                                                      |
| HttpAdmissionVerticle (one event-loop owner)         |
|  - POST /v1/jobs + health + metrics                  |
|  - bounded body/admission limit                      |
|  - decode -> canonical main envelope -> final check  |
|  - one Kafka producer, asynchronous send             |
|                                                      |
| no ConsumerVerticle, ExecutionVerticlePool, handler, |
| ProcessingWindow, consumer assignment, or offset    |
+---------------------------+--------------------------+
                            | broker-acknowledged append
                            v
                    jobs.main.v1 / Kafka
```

HTTP and worker processes do not share Vert.x contexts, producer/consumer
ownership, handler permits, queues, threads, or processing-window budgets.
Co-locating those roles would be a new architectural decision and would need a
new failure/capacity model.

### 5.2 Level 2: consumer verticle and partition ownership

Four partitions are shown for clarity; Spec 002 defaults main and retry to
twelve. Assignment is broker-managed and changes during rebalances. Both roles
explicitly use classic protocol with CooperativeStickyAssignor only, preserving
unaffected partition owners during partial revocation. This does not pin job IDs
to pods or fence a moved partition's old external effects. Static membership is
deferred. The [C12 task record](docs/tasks/C12-cooperative-sticky.md) records the
broker-backed continuity checks and their results; the broader
[Spec 005](specs/005-partition-reassignment-chaos.md) chaos matrix remains separate.

<table>
  <tr>
    <td><img src="docs/diagrams/kafka-poll-event-loop-overview.png" alt="Kafka polling and event-loop behavior"></td>
    <td><img src="docs/diagrams/kafka-partition-offset-examples.png" alt="Kafka partition offset and commit examples"></td>
  </tr>
  <tr>
    <td align="center"><strong>Polling and event-loop overview</strong></td>
    <td align="center"><strong>Partition offset and safe-prefix examples</strong></td>
  </tr>
</table>

The diagram is a pod-level view, not a claim that every worker pod has its own
event-loop thread or dedicated execution thread. Vert.x deploys the consumer
and execution verticles, while `KafkaWorker`, its partition dispatchers, and
commit state run on the consumer owner context. One `ConsumerVerticle` polls
Kafka and fetches at most two records per configured poll batch.

A fetch becomes retained work before dispatch. It remains in the process-wide
window while queued, running, waiting for retry/DLQ acknowledgment, or
completed but uncommitted. The window pauses intake at 1,000 records or 16 MiB
and resumes below half of both adjusted watermarks. Polls stop adding to the
window while it is paused, but already retained work and Kafka heartbeats
continue to be serviced. The Kafka client is also configured with the same
small fetch limits to bound overshoot.

No single Kafka poll pushes every record into handlers. The
`ImmediateJobDispatcher` admits the batch into per-job and per-partition
queues, then starts runnable lane heads only while the main adaptive limit or
retry concurrency/rate gate has capacity. For 100 delivered records, the
first effect can therefore be 100 retained/queued records, with only the
currently permitted subset running. Queue wait is separate from handler latency.

Within a stable ownership interval for one topic, one `jobId` has at most one
running execution on that owner. Different `jobId` values may run concurrently.
The same `jobId` may run in the main and retry topics independently; replay,
rebalance movement, and duplicate handoffs remain possible.

The Kafka group offset advances only across a completed record prefix and only
after the broker acknowledges the matching commit. Handler success and
acknowledged retry/DLQ handoff advance prefix eligibility; failed publication
does not rerun the handler and leaves the source incomplete.

#### Concrete offset examples

Kafka commits a **next offset**, not a set of individual record identifiers.
The examples below assume the partition assignment includes P0–P3 and that all
record deliveries are retained in offset order:

| Partition | Delivered offsets | Current completion state | Safe continuous commit |
| --- | --- | --- | --- |
| P0 | 10, 11, 12 | 10 complete; 11 incomplete; 12 complete out of order | Commit 11; offset 11 blocks P0. After 11 completes, commit 13. |
| P1 | 20, 21, 22 | 20, 21, 22 complete | Commit 23. |
| P2 | 7, 8, 9 | 7 complete; 8, 9 incomplete | Commit 8. |
| P3 | 40, 41, 42 | 42 complete out of order; 40, 41 incomplete | No commit past 40. After 40 and 41 complete, commit 43. |

The P0 example demonstrates an important case: offset 12 may complete before
offset 11, but P0 cannot bypass offset 11. The P3 example also preserves delivery
order even though out-of-order completions occur.

After each safe prefix advances and receives broker acknowledgment, independent
partition commits could be:

```text
P0 -> 13
P1 -> 23
P2 -> 8
P3 -> 43
```

Each value is the offset where that partition should continue on replay. P2
commits 8 because offsets 7 and lower are complete; it does not imply that
offset 8 or 9 has completed. P0's 13 does not imply completion of records in P1,
P2, or P3. Commits are independent per partition. A commit snapshot containing
all four offsets is still sent only after each prefix in that snapshot is safe
and only one Kafka commit request may be outstanding at a time.

```text
Producer: key = canonical jobId
              |
              v
       Kafka topic: jobs.main.v1
       +---------------------------+
       | P0 | P1 | P2 | P3 | ...   |
       +---------------------------+
       Consumer group: job-main-v1
       Example assignment: P0,P1 -> pod A; P2,P3 -> pod B

+----------------------------------+  +----------------------------------+
| Main worker pod A                |  | Main worker pod B                |
| One ConsumerVerticle             |  | One ConsumerVerticle             |
| (the pod's only Kafka poller)    |  | (the pod's only Kafka poller)    |
| Example assignment: P0, P1       |  | Example assignment: P2, P3       |
|          |                       |  |          |                       |
|          v                       |  |          v                       |
| EnvelopeValidator + dispatcher   |  | EnvelopeValidator + dispatcher   |
| OffsetCommitTracker (own offsets)|  | OffsetCommitTracker (own offsets)|
|          | handler calls only     |  |          | handler calls only     |
|          v                       |  |          v                       |
| +------------------------------+ |  | +------------------------------+ |
| | ExecutionVerticlePool        | |  | | ExecutionVerticlePool        | |
| | min(concurrency, 4) verticles| |  | | min(concurrency, 4) verticles| |
| | handlers; does not poll Kafka| |  | | handlers; does not poll Kafka| |
| +------------------------------+ |  | +------------------------------+ |
+----------------------------------+  +----------------------------------+
             |                              |
             +----- explicit commits -------+
                            |
                            v
                 Kafka group offsets
```

Each role process/pod deploys exactly one consumer verticle and one Kafka
consumer. The two boxes above are separate pods (members of the same group), not
two polling verticles in one pod. Each consumer polls only its assigned
partitions. A partition has at most one assigned consumer in the group; a
consumer may own several partitions or none. The consumer owns the per-partition
dispatchers and serializes queue, completion, handoff and commit mutations on its
context.

The consumer passes jobs, not its Kafka consumer, to an execution pool with
`min(WORKER_CONCURRENCY, 4)` event-loop verticles. These invoke nonblocking handlers
and report actual settlement to the consumer. Each execution verticle can host
multiple asynchronous invocations; pool size is not the concurrency limit.
The existing adaptive main limit and retry concurrency/rate gates still govern
starts. Workers do not own partitions, jobId gates or commit rights.

The worker checks assignment activity before invoking a queued job. A start
racing revocation remains possible; this is not external-effect fencing.
Handler timeout and latency measurement start at actual invocation, excluding
the wait for a worker context. The execution pool remains deployed while the
consumer drains, then closes after it. Verticles are logical components, not
necessarily dedicated threads.

With fixed partition counts and consistent keyed production, a jobId routes to
one partition per topic; different IDs can share a partition. The worker
validates the expected keyed partition before dispatch. Changing partition
counts can remap keys and is an operational migration.

For a non-null key, Kafka's Java default partitioner computes
`Utils.toPositive(Utils.murmur2(keyBytes)) % partitionCount`. Murmur2 is a fast,
non-cryptographic hash that gives deterministic, well-distributed key routing.
`toPositive` clears the sign bit so the result is a valid non-negative
partition index. The same serialized key and partition count therefore route
to the same partition; null keys use Kafka's different sticky-partition
behavior.

`JobRecordEncoder.key` serializes a jobId as its canonical UUID string in UTF-8.
Producers must use those same bytes and the default keyed partitioning for the
worker's key/partition validation to pass. A custom partitioner or serializer
must be coordinated with the worker's validation.

An event loop starts nonblocking operations and processes callbacks; several
handlers can be in flight while state changes stay serialized. A blocking
handler needs a bounded executor. L03 marshals handler completions back to the
owner context and rejects direct API calls from the wrong context.

---

## 6. Runtime view

### 6.0 HTTP admission

```text
HTTP client
  | POST request
  v
HttpAdmissionVerticle
  | acquire bounded permit
  | validate UTF-8 JSON, paired IDs, media type, and size
  | generate IDs only when both are omitted
  | encode key + canonical Spec 002 main envelope
  | validate final key/value through EnvelopeValidator
  v
KafkaJobPublisher -> jobs.main.v1
  | send future acknowledged -> 202
  | failure/ambiguous deadline -> 503
  `--------------------------------> no worker call, no status lookup
```

If the HTTP response times out with `503`, the send outcome may still be
ambiguous. The API does not send a second application-level record. The
admission permit remains associated with the underlying send future until it
settles, bounding unresolved publication pressure. A client that retries must
reuse stable supplied IDs and identical content; duplicate admission remains
possible and is not deduplicated durably.

### 6.1 Validate before dispatch (L01)

```text
Raw Kafka key bytes + value bytes       (Kafka worker)
                |
                v
       EnvelopeValidator
          /             \
       valid           invalid
         |                |
         v                v
 JobEnvelope or      sanitized error code
 RetryEnvelope            |
         |                v
         v          bounded DLQ publication
 JobExecution       + acknowledgment
         |
         v
 L03 dispatcher
```

The 77 L01 cases cover accepted identities/payloads/defaults and rejection of
missing/unknown fields, wrong types, invalid UUIDs or keys, malformed JSON/UTF-8,
size/nesting violations, invalid retry attempts, source coordinates, and handoff
identities. `KafkaWorkerIT` verifies malformed, oversized, and wrong-partition
records reach the DLQ with bounded samples and preserved identity where valid.

`jobId` identifies a serialization lane; `executionId` identifies an invocation.
Replay keeps both IDs; there is no durable deduplication table.

### 6.2 One lane per jobId, concurrency between lanes (L03)

```text
Partition P0, delivered in this order:

 offset 10        offset 11        offset 12
    A1               A2               B1

 Dispatcher queues:

 Job A: [ A1 RUNNING ] --> [ A2 WAITING ]
 Job B: [ B1 RUNNING ]

        A1 and B1 can overlap.
        A2 must wait for A1's gate to release.
```

A queue head starts immediately when handler capacity exists. The runtime
creates one dispatcher per assigned partition, preserves per-job FIFO within it,
and allocates the process limit across busy partitions. Main capacity adapts from
five-second handler-latency/failure windows; retry workers have independent
concurrency and a per-pod one-start-per-second token bucket.

The H03-H04 hardening keeps the process-wide active-handler cap authoritative for
real starts, not just a best-effort hint. Replacement capacity is assigned only
for partitions with runnable job-lane heads, so a blocked lane cannot continue to
consume replacement slots while another lane is ready to progress.

### 6.3 Runtime hardening: H03-H06

```text
KafkaWorker startup and resize policy
   ├─ active handler limit checked for every real start
   ├─ queue head fairness uses runnable heads, not queued-record count
   ├─ topic count mismatch => fail fast, do not resize
   ├─ new group => earliest
   ├─ established group, partition with no offset => seek only that partition to earliest
   └─ established out-of-range offset => none + visible failure
```

H05 enforces fixed topic partition counts by failing startup when an existing
main, retry, or DLQ topic has an unexpected count instead of silently expanding
it. This protects the assignment contract in Spec 002 and keeps partition keys
stable across service restarts.

H06 preserves the Kafka offset contract for group initialization. A brand-new
consumer group starts at `earliest`. An established group keeps
`auto.offset.reset=none`: when Kafka reports individual owned partitions with no
committed offset (R02), only those partitions are seeked to their earliest
retained record, then polling resumes. Committed positions on other partitions
are never altered and no synthetic completion offset is committed. An
out-of-range committed offset is not silently reset; it fails visibly, which
prevents a hidden offset jump that would skip lost work.

### 6.4 Completion and safe-prefix commits (L02)

Kafka's committed position is a next offset per partition, not a per-record
completion flag. Committing 13 resumes at 13; doing so while 10 is unfinished
would skip work.

```text
Step                      Offset 10   Offset 11   Offset 12   Safe progress
                          A1          A2          B1

Start A1 and B1            RUNNING     WAITING     RUNNING     none
B1 finishes               RUNNING     WAITING     COMPLETE    none
A1 finishes; A2 starts     COMPLETE    RUNNING     COMPLETE    commit 11
A2 finishes               COMPLETE    COMPLETE    COMPLETE    commit 13
Broker acknowledges 13    <---------- release retained entries ---------->
```

“None” means no new commit for this partition; it does not erase an earlier
commit. `beginCommit()` scans delivered records in order and stops at the first
incomplete one. Offset gaps are allowed. One commit request may be outstanding;
success releases only the acknowledged snapshot; failure retains results.

The 17 L02 cases cover incomplete prefixes, gaps, independent partitions/topics,
immutable snapshots, serialized requests, failed commits, record bounds, stale or
foreign handles, invalid inputs, simulated crash/replay, and 40 deterministic
shuffled completion schedules. Completed-but-uncommitted records still count
toward the record bound.

### 6.4 Capacity release versus gate release

```text
                          handler actually stops
                                   |
                        +----------+----------+
                        |                     |
                     success                failure
                        |                     |
                release capacity      release capacity
                complete record       keep record incomplete
                release Job A gate    keep Job A gate
                        |                     |
                  A2 may start         HANDOFF_PENDING
                                              |
                              publish retry/DLQ
                                   /                \
                              send fails         broker ACK
                                  |                  |
                          keep gate/record     complete record
                          retry same send      release Job A gate
                          do not rerun A1            |
                                                A2 may start
```

For supported handlers the returned future completes only after work has
actually stopped. While failed A1 awaits publication, job B may use the freed
handler slot but A2 stays blocked. The worker retries the same bounded record
after a failed send and does not invoke the handler again. A never-finishing
handler keeps its gate and capacity; a null future violates the contract and
leaves the submission `STUCK`. Shutdown pauses intake and drains for up to 30
seconds; after the deadline, outstanding records remain uncommitted for replay.
Confirmed cancellation for arbitrary handlers is not provided.

### 6.5 Main and retry overlap

```text
jobs.main.v1                         jobs.retry.v1
Group: job-main-v1                    Group: job-retry-v1
Main worker                          Retry worker (separate process)
      |                                      |
   A1 fails                                  |
      +--- publish retry A1 ---------------->|
      | wait for broker ACK                  v
      v                                 retry A1 RUNNING
 ACK received                                |
 release main Job A gate                     |
      v                                      v
 main A2 RUNNING                        retry A1 RUNNING
          \__________________________________/
                   overlap is allowed
```

Retry workers execute their own topic directly and never forward to main.
Matching partition numbers across topics create no shared lock. Retry envelopes
carry attempt history and source provenance; `failedSource` refers to the record
that previously failed.

### 6.6 Ownership revocation (L05)

`revokeOwnership()` is a context-confined hook that stops admission and dispatch;
late handler completions, handoff acknowledgments, and commit results from that
dispatcher do not advance local state. The caller discards the old dispatcher and
builds a fresh dispatcher/tracker for reassigned partitions.

```text
Old owner: A RUNNING, B QUEUED
                 |  revokeOwnership()
                 v
       no more admission/dispatch; late local callbacks ignored
                 |
New owner: fresh tracker + dispatcher; broker may replay A; handler may run again
```

Revocation does not cancel in-flight handler work or fence external effects, and
an ignored local callback does not prove a sent commit was rejected. Tests cover
this library boundary, not a live consumer-group rebalance.

### 6.7 Bounded retained-work window (L06)

`ProcessingWindow` is a thread-safe, process-scoped ledger. Each fetched batch
reserves its record count and key/value bytes, held until the source offset
commit is acknowledged; handler success or handoff acknowledgment alone does not
release capacity.

```text
              retained work (count OR bytes reaches high watermark)
  intake open -------------------------------------------------> paused
       ^                                                           |
       +---------------- both dimensions below 50% ----------------+

 pauseAt = hard bound - one configured fetch batch
 hard bound = 1,000 records OR 16 MiB (constructor-configurable)
```

`ProcessingWindowKafkaController` pauses/resumes assigned partitions through the
Vert.x Kafka per-partition API, not the global ReadStream. The worker bounds
fetches to two records/2 MiB against the 1 MiB topic record cap and keeps a
fetched record locally if it cannot yet reserve capacity; nothing is dropped or
dispatched outside the window. Five unit tests cover thresholds, hysteresis, one
bounded overshoot, and reservation lifecycle; `ProcessingWindowKafkaIT` covers
pause/poll/commit/resume.

---

### 6.8 Runtime scenarios: 20,000 requests/day; thirteen main partitions; seven main pods

> [**Visual atlas: view all 49 Mermaid runtime diagrams**](docs/runtime-scenario-visuals.md)

**Scenario assumptions (illustrative deployment, not current Spec 002 defaults).**
The main topic `jobs.main.v1` is pre-created with **13 fixed partitions** and receives
**20,000 new requests/day**. That is **833.3/hour** or **0.2315/second** on a
24-hour arithmetic mean. **1,317/hour** (**0.366/second**) is the assumed
**busy-hour arrival rate**, *not* the mean derived from 20,000/day and not a
guaranteed maximum burst rate. The example uses **7 main-worker pods**, one
`KafkaWorker`/consumer per pod, all joining `job-main-v1`. Retry-worker pods
belong to another group and must be sized separately. Assume keys are reasonably
balanced, all consumers are healthy, and the deployment can process jobs faster
than arrivals when no fault is present. These are proposed test cases, not
claims that the corresponding end-to-end tests have run.

| Dimension | Result / implication |
| --- | --- |
| Main partitions | 13; up to 13 active main consumers if enough pods exist |
| Main pods | 7; **all 7 assigned**, with 6 pods owning 2 partitions and 1 pod owning 1 under balanced assignment |
| Main partitions per active pod | 1–2 with a balanced assignment; assignments can change at rebalance |
| Mean arrival rate | 833.3/hour = 13.89/min = 0.2315/s cluster-wide |
| Busy-hour planning rate | 1,317/hour = 21.95/min = 0.366/s cluster-wide |
| Evenly distributed busy hour | ~101.3 jobs/hour per partition (~1.69/min); skew is possible |
| Queueing model | Kafka backlog + bounded fetched/in-flight records; not one thread per partition |
| Throughput bottleneck | Seven active consumers, job duration, per-pod adaptive permits, downstream capacity and offset/pause effects; partition count alone is not the handler-concurrency ceiling |

**Capacity test formula.** If an active pod sustains `c` independent,
nonblocking handler executions of average duration `d` seconds, its idealized
handler capacity is `3600*c/d` jobs/hour, before downstream saturation,
skew, pauses, commit stalls, failures and retries. Across seven active pods the
ideal bound is `7*3600*c/d`. At `d = 180s`, `c = 1` gives 140/hour
cluster-wide (below busy-hour arrivals); `c = 10` gives 1,400/hour
(only slight ideal headroom). At `d = 60s`, `c = 4` gives 1,680/hour.
These are *hypotheses to load-test*, not throughput guarantees. A 1,317/hour
busy hour is not proof that microbursts cannot exceed the capacity/window.

#### Positive/expected runtime paths

| ID | Scenario | Expected behavior / observable assertion |
| --- | --- | --- |
| [R-P01](docs/runtime-scenario-visuals.md#r-p01-all-7-main-pods-start-simultaneously-on-an-empty-group) | All 7 main pods start simultaneously on an empty group | Group stabilizes with all 7 consumers assigned partitions (six with two, one with one under balanced assignment); no records lost |
| [R-P02](docs/runtime-scenario-visuals.md#r-p02-1317-new-requests-arrive-evenly-within-a-busy-hour) | 1,317 new requests arrive evenly within a busy hour | Seven assigned pods consume their partitions; distinct jobIds run concurrently up to available permits; lag stays bounded if measured service capacity exceeds arrivals |
| [R-P03](docs/runtime-scenario-visuals.md#r-p03-20000-jobs-arrive-across-one-day-with-quieter-hours) | 20,000 jobs arrive across one day with quieter hours | Kafka buffers arrival variance; no need to spin up a thread per message; monitor queue age as well as lag |
| [R-P04](docs/runtime-scenario-visuals.md#r-p04-two-successive-messages-with-same-jobid-share-a-partition) | Two successive messages with same jobId share a partition | Second waits behind first in that partition's per-job FIFO gate; unrelated IDs can overlap |
| [R-P05](docs/runtime-scenario-visuals.md#r-p05-different-jobs-finish-out-of-offset-order) | Different jobs finish out of offset order | `OffsetCommitTracker` commits only the complete contiguous prefix for each partition; later completed records remain retained |
| [R-P06](docs/runtime-scenario-visuals.md#r-p06-slow-but-healthy-downstream-reduces-available-permits) | Slow but healthy downstream reduces available permits | Adaptive limiter reduces admission/concurrency, window pauses partition intake, then resumes below low watermark; Kafka retains backlog |
| [R-P07](docs/runtime-scenario-visuals.md#r-p07-an-assigned-pod-terminates-after-its-handler-and-offset-commit-complete) | An assigned pod terminates *after* its handler and offset commit complete | Surviving consumers rebalance and continue at committed next offsets; a replacement pod may take ownership |

#### Negative/failure runtime paths (failure injection and recovery)

| ID | Trigger / negative scenario | Expected handling and test oracle |
| --- | --- | --- |
| [R-N01](docs/runtime-scenario-visuals.md#r-n01-7-pods-and-13-partitions) | 7 pods and 13 partitions | All seven pods receive partitions, but six own two partitions and one owns one; validate uneven per-pod loads and process-level limiter contention |
| [R-N02](docs/runtime-scenario-visuals.md#r-n02-all-7-assigned-pods-fail) | All 7 assigned pods fail | No consumers remain to process 13 partitions until pods restart or replacements join; Kafka retains uncommitted records within retention |
| [R-N03](docs/runtime-scenario-visuals.md#r-n03-one-active-pod-crashes-before-handler-completion-or-offset-commit) | One active pod crashes before handler completion or offset commit | Its uncommitted records replay on a new owner; target-side idempotency must withstand repeated external effects |
| [R-N04](docs/runtime-scenario-visuals.md#r-n04-pod-crashes-after-irreversible-handler-success-but-before-offset-acknowledgment) | Pod crashes *after* irreversible handler success but *before* offset acknowledgment | Record replays despite completed effect. Verify same `(jobId, executionId)` cannot produce duplicate business effects at target |
| [R-N05](docs/runtime-scenario-visuals.md#r-n05-rolling-restarthpa-scale-updown-triggers-rebalance-during-a-3-minute-handler) | Rolling restart/HPA scale-up/down triggers rebalance during a 3-minute handler | Revocation stops new admission but does **not** cancel/fence old effects; new owner can replay concurrently. Expose duplicate-overlap window; external fencing is out of scope |
| [R-N06](docs/runtime-scenario-visuals.md#r-n06-all-7-pods-are-available-but-partition-key-skew-puts-most-jobs-on-p0) | All 7 pods are available but partition-key skew puts most jobs on P0 | P0 lag/oldest age rises while other owners are underutilized; no automatic work-stealing of P0 records across consumers |
| [R-N07](docs/runtime-scenario-visuals.md#r-n07-a-permanently-hung-handler-holds-earliest-uncommitted-offset) | A permanently hung handler holds earliest uncommitted offset | Later finished records cannot advance that partition's committed prefix; retained-work window may saturate. Alert on stuck age and stalled committed offset |
| [R-N08](docs/runtime-scenario-visuals.md#r-n08-offset-10-hangs-while-11100-complete) | Offset 10 hangs while 11–100 complete | Committing 101 would lose offset 10; verify tracker refuses gap-skipping and retained entries count toward window |
| [R-N09](docs/runtime-scenario-visuals.md#r-n09-kafka-commit-request-times-out-outcome-unknown) | Kafka commit request times out; outcome unknown | Do not infer a failure or safe release; retain conservatively, retry/reconcile commits, and tolerate replay |
| [R-N10](docs/runtime-scenario-visuals.md#r-n10-commit-broker-acknowledgment-is-lost-after-broker-persisted-the-commit) | Commit broker acknowledgment is lost after broker persisted the commit | Worker may believe commit failed; no unsafe release or false exactly-once claim; verify eventual recovery |
| [R-N11](docs/runtime-scenario-visuals.md#r-n11-kafka-unavailable-for-30-minutes-during-busy-hour) | Kafka unavailable for 30 minutes during busy hour | About 659 *new* main requests would arrive if producers can still publish or buffer them; if broker unavailable, producer publish may fail and must be retried externally. On restoration, drain existing Kafka backlog while lag/age are monitored |
| [R-N12](docs/runtime-scenario-visuals.md#r-n12-kafka-outage-extends-beyond-topic-retention-or-disk-capacity) | Kafka outage extends beyond topic retention or disk capacity | Pending records can expire or producers can fail; offset-based design does not guarantee recovery once retained data disappears |
| [R-N13](docs/runtime-scenario-visuals.md#r-n13-retryable-handler-failure-and-retry-publish-fails) | Retryable handler failure and retry publish fails | Keep failed source incomplete and same-job gate held; retry identical handoff publication without re-invoking the handler |
| [R-N14](docs/runtime-scenario-visuals.md#r-n14-retry-publish-succeeds-then-source-pod-dies-before-commit) | Retry publish succeeds, then source pod dies before commit | Source replays and can publish duplicate retry handoff; `handoffId` identifies duplicate but does not suppress it by itself |
| [R-N15](docs/runtime-scenario-visuals.md#r-n15-a-main-successor-for-job-a-arrives-while-older-job-a-is-running-on-retry-topic) | A main successor for job A arrives while older job A is running on retry topic | Separate consumer groups/gates allow concurrent main and retry attempts; require downstream concurrency tolerance or future cross-topic fencing |
| [R-N16](docs/runtime-scenario-visuals.md#r-n16-retry-worker-pods-absentunhealthy-while-main-workers-are-healthy) | Retry-worker pods absent/unhealthy while main workers are healthy | Main throughput can continue but `jobs.retry.v1` lag/oldest age grows independently; no main pod automatically consumes retry work |
| [R-N17](docs/runtime-scenario-visuals.md#r-n17-retry-storm-after-a-transient-dependency-outage) | Retry storm after a transient dependency outage | One-start/second/pod retry throttle and retry concurrency limit reduce retry pressure; check backlog growth, downstream recovery and starvation |
| [R-N18](docs/runtime-scenario-visuals.md#r-n18-invalidoversizedwrong-partition-input-in-main-topic) | Invalid/oversized/wrong-partition input in main topic | Validate before handler; publish bounded diagnostic DLQ record and wait for ACK before marking source complete |
| [R-N19](docs/runtime-scenario-visuals.md#r-n19-dlq-publication-fails-during-malformed-record-handling) | DLQ publication fails during malformed-record handling | Invalid source cannot be safely committed; keep it pending, back off/retry publication, monitor stuck DLQ handoffs |
| [R-N20](docs/runtime-scenario-visuals.md#r-n20-adaptive-main-limiter-falls-below-sustainable-required-capacity-due-to-elevated-failureslatency) | Adaptive main limiter falls below sustainable required capacity due to elevated failures/latency | Lag and oldest age climb; verify limiter stabilization/recovery without overwhelming downstream dependencies |
| [R-N21](docs/runtime-scenario-visuals.md#r-n21-per-process-1000-record16-mib-processing-window-hits-high-watermark) | Per-process 1,000-record/16 MiB processing window hits high watermark | Intake pauses for owned partitions; previously polled/reserved records remain bounded; resume only after acknowledged offset commits free sufficient capacity |
| [R-N22](docs/runtime-scenario-visuals.md#r-n22-a-rebalance-occurs-while-a-consumer-has-paused-partitions-and-retained-work) | A rebalance occurs while a consumer has paused partitions and retained work | Old owner must stop admission and discard revoked tracking; new owner reconstructs from Kafka offsets without inheriting stale local state |
| [R-N23](docs/runtime-scenario-visuals.md#r-n23-consumer-exceeds-maxpollintervalms-due-to-blocking-handler-or-event-loop-starvation) | Consumer exceeds `max.poll.interval.ms` due to blocking handler or event-loop starvation | Consumer may lose group membership and replay occurs; verify handler is nonblocking and poll/heartbeat progress remains healthy |
| [R-N24](docs/runtime-scenario-visuals.md#r-n24-thirteen-partitions-hit-hot-spot-processing-and-operator-increases-main-pods-7-20) | Thirteen partitions hit hot-spot processing and operator increases main pods 7 → 20 | Only 13 of 20 consumers can own partitions; additional pods beyond 13 do not fix a single hot partition; improve per-owner execution capacity or revisit partition/key strategy |
| [R-N25](docs/runtime-scenario-visuals.md#r-n25-partition-count-changed-from-13-to-26-in-place) | Partition count changed from 13 to 26 in place | Kafka key-to-partition mapping can change, breaking intended same-job lane assumptions for existing records; require controlled migration/repartition plan |
| [R-N26](docs/runtime-scenario-visuals.md#r-n26-topic-receives-1317-requests-in-one-minute-not-spread-over-an-hour) | Topic receives 1,317 requests in one minute, not spread over an hour | Short-term backlog/window pressure can be much higher than hourly-average model suggests; test burst absorption and recovery, not just hourly arithmetic |
| [R-N27](docs/runtime-scenario-visuals.md#r-n27-poison-handler-always-fails-repeatedly-routed-into-retry-and-then-dlq) | Poison handler always fails, repeatedly routed into retry and then DLQ | Verify retry attempt bound, terminal DLQ handoff ACK, no endless source re-execution from handoff-send failures |
| [R-N28](docs/runtime-scenario-visuals.md#r-n28-group-has-unstable-membership-repeated-pod-crash-loops-or-network-flaps) | Group has unstable membership (repeated pod crash loops or network flaps) | Rebalances cause interrupted ownership and replay; alert on rebalance frequency and duplicate-effect rate |
| [R-N29](docs/runtime-scenario-visuals.md#r-n29-kafka-broker-leader-changes-during-commitretry-handoff) | Kafka broker leader changes during commit/retry handoff | Timeouts/ambiguous outcomes can cause replay or duplicate publication; enforce source-commit ordering and idempotent downstream operations |
| [R-N30](docs/runtime-scenario-visuals.md#r-n30-after-scaling-beyond-13-pods-consumer-has-zero-partitions-but-still-reports-ready) | After scaling beyond 13 pods, consumer has zero partitions but still reports Ready | Readiness alone overstates useful capacity; export owned-partition count and active processing metrics per pod |
| [R-N31](docs/runtime-scenario-visuals.md#r-n31-external-side-effect-succeeds-then-handler-future-never-completes) | External side effect succeeds then handler future never completes | Contract violation can leave in-flight work stuck and later replayed; expose execution timeout/age, require safe cancellation or recovery policy |
| [R-N32](docs/runtime-scenario-visuals.md#r-n32-one-partition-has-too-many-jobs-for-one-active-pod-despite-6-other-healthy-pods) | One partition has too many jobs for one active pod despite 6 other healthy pods | Another consumer cannot simultaneously own that partition within the same group; partition-level headroom and key distribution determine scaling |

#### Timeline scenarios: pods joining and dying mid-flight

These timelines supplement R-P01–R-N32. Partition assignments below are
**examples**, not promises about the selected Kafka assignor. Each pod contains
one consumer and one shared process-level limiter/window; it may own several
partitions. A rebalance changes ownership, not the number of Kafka records.

**R-T01 — Pod 8 joins halfway through a 1,317-request busy hour (scale 7 → 8).** [View diagram](docs/runtime-scenario-visuals.md#r-t01-pod-8-joins-halfway-through-a-1317-request-busy-hour-scale-7-8)

1. At 00:00, 7 pods own all 13 partitions: six own two and one owns one
   (balanced example). Producers continuously enqueue jobs by jobId.
2. At 00:30, ~658–659 of the busy-hour's 1,317 **arrivals** have occurred
   under uniform arrival assumptions. This is not necessarily the Kafka lag:
   many may already have completed and committed.
3. Pod 8 starts, subscribes to `job-main-v1`, and the group rebalances.
   Under a balanced arrangement, **5 pods own two partitions and 3 own one**.
   Which partitions move depends on the assignor and membership.
4. Existing owners cease admission on revoked partitions. The new owner
   resumes from **committed next offsets**, rebuilds in-memory per-job gates,
   and reprocesses any delivered-but-uncommitted records.
5. Cooperative sticky assignment preserves unaffected partition owners and their
   local work; this is not a zero-pause latency guarantee. Capacity may improve because one previously double-assigned
   worker gives up a partition, but total throughput is **not guaranteed**
   to improve if downstream limits dominate.
6. **Critical negative case:** an old handler still producing effects after
   revocation can overlap replay on Pod 8. The current design does not fence
   those external effects. Verify target idempotency, offset safety, job age,
   rebalance duration and no lost requests.

**R-T02 — Pod 3 dies abruptly halfway through executing two partitions (7 → 6).** [View diagram](docs/runtime-scenario-visuals.md#r-t02-pod-3-dies-abruptly-halfway-through-executing-two-partitions-7-6)

1. At 00:30, Pod 3 owns (example) P4 and P11. It is running job A at P4
   offset 500, and job B at P11 offset 900. Later offsets may have completed
   out of order.
2. Kill Pod 3 without graceful shutdown (SIGKILL/node loss). Its Kafka
   consumer stops heartbeating; after group failure detection and rebalance,
   the remaining 6 pods acquire all 13 partitions. Balanced counts become
   **five pods with two partitions and one with three**.
3. The new P4/P11 owners resume from *committed* offsets, potentially before
   500/900, and replay uncommitted jobs. Completed-but-uncommitted work may
   execute again. The worker's in-memory dispatcher state is lost.
4. Verify no unsafe commit past incomplete offsets, bounded backlog recovery,
   duplicates recognized by the downstream idempotency contract, and alerts
   on loss of consumer membership. If the failed process can still complete
   external work during a network partition (rather than true SIGKILL),
   concurrent execution remains possible without fencing.
5. At the busy-hour uniform arrival rate, ~22 additional **new** jobs arrive
   cluster-wide per minute of disrupted processing; actual lag depends on
   the work the six healthy pods continue to process.

**R-T03 — Graceful pod termination during a long-running job.** [View diagram](docs/runtime-scenario-visuals.md#r-t03-graceful-pod-termination-during-a-long-running-job)
Pause intake, stop new dispatch, drain up to the current 30-second shutdown
deadline, commit only eligible prefixes; if a handler takes 180 seconds,
shutdown may expire and the new owner will replay it. Confirm Kubernetes
termination-grace-period is coordinated with the drain policy. Graceful
termination is **not** guaranteed exact-once work.

**R-T04 — Pod replacement returns after R-T02 (6 → 7).** [View diagram](docs/runtime-scenario-visuals.md#r-t04-pod-replacement-returns-after-r-t02-6-7)
The replacement joins the group, causing another rebalance. Assignment can
return to six pods with two partitions and one with one. Recovery must not
assume the replacement regains its original partitions. Confirm queue-age
recovery and that already committed offsets are not replayed as fresh work.

**R-T05 — Scale all the way from 7 → 13 pods during backlog.** [View diagram](docs/runtime-scenario-visuals.md#r-t05-scale-all-the-way-from-7-13-pods-during-backlog)
Each pod can own one of the 13 partitions after rebalance. This can increase
per-pod execution/window budgets available to busy partitions, but it cannot
split one hot partition across multiple group consumers. Scaling 13 → 14
leaves at least one consumer unassigned.

**R-T06 — Pod joins while a retry handoff is awaiting broker ACK.** [View diagram](docs/runtime-scenario-visuals.md#r-t06-pod-joins-while-a-retry-handoff-is-awaiting-broker-ack)
An old owner may receive an ACK after revocation, but cannot safely assume it
owns or committed the source. A new owner may replay and publish the same
`handoffId`; downstream must handle duplicate handoffs. Retry-worker ownership
is separate and does not share main-topic jobId gates.

**R-T07 — Partition ownership changes during an ambiguous commit timeout.** [View diagram](docs/runtime-scenario-visuals.md#r-t07-partition-ownership-changes-during-an-ambiguous-commit-timeout)
Capture committed offsets before and after the rebalance. A late old-owner
commit/ACK must not be mistaken for proof that the successor's in-memory
tracker is complete. Inject broker delay, lost ACK, then restart/reassign;
verify retained records are either safely committed or replayed, never skipped.

**R-T08 — Repeated 7 → 8 → 7 autoscaling while jobs run.** [View diagram](docs/runtime-scenario-visuals.md#r-t08-repeated-7-8-7-autoscaling-while-jobs-run)
Measure rebalance thrashing, replay count, duplicate effect attempts, stall
duration, and useful throughput. Cooperative assignment is now configured and
validated in C12 at three partitions and repeated 1 → 2 → 1 membership changes.
This larger autoscaling scenario, stabilization policy, and static membership
remain unvalidated; see the [chaos ledger](docs/CHAOS.md).

**R-T09 — Two pod failures during the same busy hour (7 → 5).** [View diagram](docs/runtime-scenario-visuals.md#r-t09-two-pod-failures-during-the-same-busy-hour-7-5)
All 13 partitions remain assigned if five consumers survive, but balanced
assignment becomes three pods with three partitions and two with two.
Backpressure and process-level permit/window contention increase; calculate
time to drain backlog rather than asserting that two surviving partitions
become idle.

**R-T10 — Pod joins while P0 has a stuck offset and a full retained window.** [View diagram](docs/runtime-scenario-visuals.md#r-t10-pod-joins-while-p0-has-a-stuck-offset-and-a-full-retained-window)
If P0 moves, the incoming owner replays from the last committed next offset.
That may reset local in-flight state but does not fix a poisonous or indefinitely
hanging handler; ensure an explicit timeout/recovery policy or alert escalation.
Do not interpret a rebalance as successful business-level recovery.

**Recommended acceptance checks:** for R-T01/R-T02, record (a) owner mapping
before/after; (b) each partition's committed next offset; (c) record
`jobId`/`executionId` and start/stop times; (d) any external effect count;
(e) lag/oldest age and rebalance duration; (f) retry/DLQ ACKs and duplicates.
Tests must distinguish a hard-crashed pod from a slow/network-partitioned pod.

**Verification/observability gates.** For every scenario capture:
assigned partitions and consumer-group generation; main/retry/DLQ lag and
oldest-unprocessed age by partition; delivered/retained record count and bytes;
window pause/resume; active and permitted handler counts; per-job gate waits;
handler outcome/latency; failed/acknowledged handoffs; source commit proposed,
acknowledged or failed; rebalance count/duration; replay and duplicate-effect
evidence. Separate **observed integration evidence** from **expected behavior**
until executed under Testcontainers/Compose or Kubernetes fault injection.

**Architecture decision checkpoint.** At thirteen partitions, seven main-worker replicas all do useful work,
with six owning two partitions and one owning one in a balanced assignment.
Scaling toward thirteen pods can reduce partitions per pod, but ownership changes
can replay uncommitted records and overlap prior in-flight effects.
Do **not** change partition count casually, because keyed ordering may change.
Do **not** claim exactly-once handler effects or strict main/retry job exclusion:
the accepted Kafka-only design requires target-side idempotency and accepts
unfenced execution under rebalance. If guaranteed exclusive ownership,
durable per-job interrogation, or partition-independent scaling becomes a
requirement, propose a new ADR (e.g. durable claim/fencing or request inbox)
with explicit spec and recovery-contract changes.

### 6.9 Proposed external-service pressure path (Spec 007)

**Status:** core extension implemented and verified on the Spec 007 branch;
production REST/database client wiring remains caller-owned.

The handler-owned REST/DB adapters are responsible for translating typed client
outcomes into pressure events. The worker does not inspect exception strings,
HTTP response bodies, or SQL text:

```text
Job handler
    |
    | REST 503 / unavailable       REST or DB deadline
    v                              v
registered adapter outcome ----> typed pressure signal
                                    |
                                    | invocation identity + logical dependency
                                    v
                         main-worker adaptive limiter latch
                                    |
                                    v
                 halve shared per-process main permit limit
                 at most once per five-second window
                                    |
                                    v
                 two healthy windows before +1 recovery
```

A REST `503` maps to `UNAVAILABLE/REST`. A typed database overload or
unavailability maps to `UNAVAILABLE/DATABASE`. Confirmed REST or database
deadlines map to `TIMEOUT` for their dependency class. Ordinary HTTP errors,
constraint violations, permanent job failures, and arbitrary exceptions are not
pressure unless a reviewed adapter rule explicitly maps a typed outcome.

The first explicit pressure event in a window is sufficient to halve the main
limit, including with zero completed attempts. Multiple reports from one
invocation or one window cannot cause multiple decreases. Existing handlers
continue until their futures settle; a lower limit stops replacement starts.
Recovery is delayed for two consecutive qualifying healthy windows and then adds
only one permit per healthy window.

An external-operation timeout is ambiguous: it is not proof that an external
effect failed or rolled back. Recording pressure does not release a permit,
jobId gate, retained-window reservation, or source offset. The handler future
must confirm that execution stopped before failure routing can publish retry or
DLQ work. Main and retry budgets remain independent, and the accepted duplicate
effects/replay limitations remain unchanged.

The pressure path exposes bounded counters for dependency/category and
adaptive-decision reasons, while omitting URLs, hosts, payloads, queries,
credentials, and response bodies. `JobHandler` supplies a per-invocation
reporter; reviewed REST/database adapters classify typed outcomes before
reporting and do not inspect exception text.

---

## 7. Deployment view

The Helm chart packages all roles from the same immutable image. [Spec 009](specs/009-helm-kubernetes-deployment.md)
defines two modes: **split** as the independently scalable default and
**combined** as a co-located HTTP/main-consumer pod topology.

### 7.1 Option B: split mode (default)

```mermaid
C4Deployment
    title Option B - Split Deployment Mode (default)

    Person_Ext(client, "HTTP Client", "Publishes jobs through the admission API")

    Deployment_Node(kubernetes, "Kubernetes Cluster", "Helm release", "Runs frontend and worker roles") {
        Deployment_Node(traffic, "Ingress / routing layer", "Optional", "Routes external HTTP traffic") {
            Container(service, "Frontend ClusterIP Service", "Kubernetes Service", "Selects HTTP frontend pods only")
        }

        Deployment_Node(frontend, "Frontend Deployment", "2 pods", "Producer-only HTTP admission") {
            Container(http, "HTTP Frontend Pod", "Kubernetes Pod", "HttpApiMain plus Kafka producer")
        }

        Deployment_Node(main, "Main Worker Deployment", "N pods", "Consumes jobs.main.v1") {
            Container(mainWorker, "Main Worker Pod", "Kubernetes Pod", "WorkerMain, WORKER_ROLE=main")
        }

        Deployment_Node(retry, "Retry Worker Deployment", "M pods", "Consumes jobs.retry.v1") {
            Container(retryWorker, "Retry Worker Pod", "Kubernetes Pod", "WorkerMain, WORKER_ROLE=retry")
        }
    }

    Deployment_Node(kafka, "Kafka", "3 brokers", "Durable record and consumer-offset backlog") {
        ContainerQueue(mainTopic, "jobs.main.v1", "Kafka topic", "main records; group job-main-v1")
        ContainerQueue(retryTopic, "jobs.retry.v1", "Kafka topic", "retry records; group job-retry-v1")
        ContainerQueue(dlqTopic, "jobs.dlq.v1", "Kafka topic", "exhausted or invalid work")
    }

    Rel(client, traffic, "POST /v1/jobs", "HTTPS or configured ingress")
    Rel(traffic, service, "Routes HTTP", "TCP")
    Rel(service, http, "Load balances", "HTTP")
    Rel(http, mainTopic, "Publishes canonical main records", "Kafka producer")
    Rel(mainWorker, mainTopic, "Polls and commits", "job-main-v1")
    Rel(mainWorker, retryTopic, "Publishes acknowledged retry handoff", "Kafka producer")
    Rel(retryWorker, retryTopic, "Polls and commits", "job-retry-v1")
    Rel(retryWorker, dlqTopic, "Publishes acknowledged DLQ handoff", "Kafka producer")
```

The frontend pods do not consume Kafka or create handlers. The main and retry
worker Deployments are separate processes and consumer groups, so HTTP
admission, main capacity, and retry capacity scale independently. Standalone
workers expose no HTTP Service or Ingress.

### 7.2 Option A: combined mode

```mermaid
C4Deployment
    title Option A - Combined Deployment Mode

    Person_Ext(client, "HTTP Client", "Publishes jobs through the admission API")

    Deployment_Node(kubernetes, "Kubernetes Cluster", "Helm release", "Runs combined and retry roles") {
        Deployment_Node(traffic, "Ingress / routing layer", "Optional", "Routes external HTTP traffic") {
            Container(service, "Frontend ClusterIP Service", "Kubernetes Service", "Targets the HTTP container port")
        }

        Deployment_Node(combined, "Combined Deployment", "2 pods by default", "HTTP and main consumption scale together") {
            Deployment_Node(pod1, "Combined Pod", "Kubernetes Pod", "Separate containers, separate JVMs") {
                Container(http1, "HTTP Container", "HttpApiMain", "Kafka producer only")
                Container(main1, "Main Worker Container", "WorkerMain", "WORKER_ROLE=main")
            }
        }

        Deployment_Node(retry, "Retry Worker Deployment", "M pods", "Consumes jobs.retry.v1 independently") {
            Container(retryWorker, "Retry Worker Pod", "Kubernetes Pod", "WorkerMain, WORKER_ROLE=retry")
        }
    }

    Deployment_Node(kafka, "Kafka", "3 brokers", "Durable record and consumer-offset backlog") {
        ContainerQueue(mainTopic, "jobs.main.v1", "Kafka topic", "main records; group job-main-v1")
        ContainerQueue(retryTopic, "jobs.retry.v1", "Kafka topic", "retry records; group job-retry-v1")
        ContainerQueue(dlqTopic, "jobs.dlq.v1", "Kafka topic", "exhausted or invalid work")
    }

    Rel(client, traffic, "POST /v1/jobs", "HTTPS or configured ingress")
    Rel(traffic, service, "Routes HTTP", "TCP")
    Rel(service, http1, "Load balances", "HTTP")
    Rel(http1, mainTopic, "Publishes canonical main records", "Kafka producer")
    Rel(main1, mainTopic, "Polls and commits", "job-main-v1")
    Rel(main1, retryTopic, "Publishes acknowledged retry handoff", "Kafka producer")
    Rel(retryWorker, retryTopic, "Polls and commits", "job-retry-v1")
    Rel(retryWorker, dlqTopic, "Publishes acknowledged DLQ handoff", "Kafka producer")
```

Combined mode keeps HTTP and main-worker runtimes in two containers in the
same pod, rather than merging them into one Java process. Scaling combined
pods scales HTTP and main-consumer membership together. The retry-worker
Deployment remains independent in both modes, and can therefore continue to
be scaled separately.

Local Compose remains the single-broker development topology. It is not the
Helm topology and does not imply that combined pods share a JVM, permit pool,
event-loop owner, or Kafka offset state.

`WorkerMain` uses `WorkerRuntime` to deploy exactly one `ConsumerVerticle`
containing a `KafkaWorker`, plus a separate execution verticle pool. Its role comes from
`WORKER_ROLE`. `HttpApiMain` deploys only the HTTP admission runtime. [compose.yaml](compose.yaml)
defines `kafka`, `http-api`, main workers, retry workers, and a `sample-producer`
tool profile; the broker uses a named volume. The local API publishes only to
`127.0.0.1:8080` and is not a production security boundary. Topics are
provisioned idempotently at worker start; the HTTP API only describes them. The three-broker,
RF 3, min ISR 2 baseline is documented, not provisioned locally.

Evidence: the Compose stack was run with two retry replicas, a persistent-volume
broker restart replayed queued main work, and malformed input reached the DLQ
(manual checks, see the [L06 record](docs/tasks/L06-backpressure-recovery.md)).
Sustained broker outage behavior has not been tested.

---

## 8. Cross-cutting concepts

- **Idempotency and replay.** A crash after handler success or handoff
  acknowledgment, before source commit, replays the record; duplicate handoffs
  are possible. Handlers must tolerate replay and concurrent duplicates using
  target-side idempotency keyed by `(jobId, executionId)`.
- **Ordering.** Per-job exclusion holds within a stable topic owner only. No
  global ordering, cross-topic exclusion, durable deduplication, exactly-once
  effects, or external-effect fencing is claimed.
- **Retention.** Offsets do not protect records from retention deletion;
  monitor lag and oldest-unprocessed age.
- **Concurrency model.** All queue, completion, and offset mutations are
  confined to the owner Vert.x context; commits are serialized per worker.
- **Downstream capacity feedback.** Main-worker handler integrations
  may attach typed `UNAVAILABLE` or `TIMEOUT` signals for registered REST or
  database dependencies. These signals are process-local policy input; they do
  not create a database/state-store dependency or a cluster-wide limit.
- **Observability.** Diagnostics carry codes, not raw payloads; DLQ samples are
  bounded (≤ 256 bytes). Spec 007 pressure labels are restricted to registered
  logical dependency names plus dependency class/category; URLs, hosts,
  requests, responses, queries, credentials, and exception messages are
  excluded.
- **Testing.** Observable invariants and crash boundaries; unit, broker
  integration, and manual Compose checks are recorded separately.

---

## 9. Architecture decisions

Status values: Accepted, Superseded. Worker and Kafka context comes from
[Spec 002](specs/002-kafka-job-scheduling.md); HTTP admission context comes from
[Spec 006](specs/006-http-admission-api.md).

### ADR 1: Kafka is the durable backlog; no database or state store

- **Status:** Accepted (supersedes Spec 001's PostgreSQL design).
- **Context:** A job scheduler normally needs durable pending state.
- **Decision:** Kafka records and consumer-group offsets hold pending work. No PostgreSQL, Flyway, job-status REST API, scheduling-state topic, or RocksDB. A producer-only HTTP admission adapter may append canonical records but owns no execution state.
- **Consequences:** Simple operations and replay from offsets. Records can expire under retention during long outages; no durable deduplication or query API.

![ADR 1: Kafka records retain work, while consumer-group offsets determine where a worker resumes after restart.](docs/diagrams/adr-01-kafka-backlog.svg)

The durable boundary is Kafka: a worker rebuilds its in-memory queues from
uncommitted records after restart. Offsets are scoped to a consumer group, topic,
and partition. They neither deduplicate handler effects nor prevent retention
from removing unfinished work (B09/B10/B18).

### ADR 2: Immediate processing; no delayed scheduling

- **Status:** Accepted (supersedes the earlier delayed-scheduling draft).
- **Decision:** A valid record runs as soon as it is its per-job queue head and a permit exists. No `scheduledAt`/`notBefore`; such fields are rejected.
- **Consequences:** No timer indexes. Waiting for a permit is backpressure, not scheduling. Delays happen only via the slower retry path.

![ADR 2: a validated queue head starts when its same-job gate and execution capacity are available; otherwise it waits for a state change.](docs/diagrams/adr-02-immediate-dispatch.svg)

There is no clock-based eligibility check. A main record can start immediately
when its lane and capacity permit; retry records additionally need rate
permission. Waiting behind another execution or a capacity limit is ordinary
backpressure (B02–B04/B07).

### ADR 3: Consumer-owned per-job lanes with keyed partitioning and execution verticles

- **Status:** Accepted.
- **Decision:** Produce with key = jobId using Kafka's default partitioner; the owning consumer verticle keeps FIFO queues and gates per jobId, then dispatches eligible heads to execution verticles. Different IDs, even in one partition, run concurrently.
- **Alternatives:** One thread per partition (loses cross-job concurrency); global locks or a lock store (violates ADR 1).
- **Consequences:** Exclusion holds only under stable ownership; rebalance replay can overlap (see section 8). Partition counts are fixed; the worker validates key/partition agreement.

![ADR 3: A1 and B1 may run concurrently, but A2 waits behind A1 in Job A's lane within the same topic.](docs/diagrams/adr-03-job-lanes.svg)

The lane is keyed by jobId, not executionId: A1 and A2 are separate invocations
of the same job. Job B can use another permit while Job A is gated. This guarantee
requires stable topic ownership; it does not fence work from a revoked owner or
coordinate the main and retry topics (B03/B04/B11/B12).

### ADR 4: Commit only completed record prefixes

- **Status:** Accepted.
- **Context:** Kafka offsets currently represent completed work, so a long-running handler keeps its source record uncommitted. An alternative is to let Kafka track admission while a durable request store tracks execution.
- **Options considered:**
  - **A. Commit the completed delivered prefix (selected and implemented):** `OffsetCommitTracker` advances only after every earlier delivered record is complete; auto-commit is disabled. **Pros:** Kafka remains the durable pending-work backlog; a pod crash naturally replays uncommitted work; no database admission path is required. **Cons:** long-running or stuck work delays the partition's committed offset and retains bounded worker capacity.
  - **B. Commit when a record is consumed, without durable admission (rejected):** commit immediately after polling or dispatch. **Pros:** Kafka lag falls quickly and consumer intake is decoupled from handler duration. **Cons:** a pod crash can lose an accepted request because neither Kafka's committed position nor another durable store retains responsibility for it.
  - **C. Commit after durable admission to a request-only database inbox (not implemented):** persist the stable request identity and payload, then commit Kafka. The database stores accepted requests only; EDR remains the execution-state system if its claim/repair semantics support that role. **Pros:** Kafka ingestion is decoupled from long-running execution; a pod loss after admission does not lose the request; the database need not duplicate EDR's execution-state history. **Cons:** a crash after the database insert but before the Kafka commit can redeliver the record, so the inbox needs a stable uniqueness key. After both admission and offset commit, normal Kafka restart will not replay that request; recovery must drain the database inbox and consult EDR. A request-only inbox does not itself coordinate competing workers or make side effects idempotent; correctness depends on EDR's ownership, repair, and terminal-state guarantees. Database outages stop admission and add write/operational cost.
- **Decision:** Keep A for this increment. Option C is a future architecture alternative and conflicts with Spec 002's Kafka-only backlog/no-database constraint; adopting it requires revising that spec and verifying the EDR claim/repair contract before implementation. Kafka can replay unadmitted requests from uncommitted offsets; it does not automatically replay a request after that offset has been committed.
- **Consequences:** A slow record holds back its partition's commit and counts against the retained-work bound; crashes replay uncommitted work. The B14–B20 worker tests exercise the implemented completion-based path.

![ADR 4: unfinished offset 10 prevents advancement past completed offsets 11 and 12; completing 10 permits next offset 13. Option B is rejected and database-inbox Option C is unimplemented.](docs/diagrams/adr-04-completed-prefix.svg)

Assume the committed next offset starts at 10. Completing records 11 and 12
cannot advance it while record 10 is unfinished. Once all three complete, 13 is
a safe commit proposal; only acknowledgment releases their retained entries.
Other partitions can commit independently, and gaps in delivered offset numbers
are allowed (B05/B15). The alternative cards are comparisons, not components of
the implemented Kafka-only system.

### ADR 5: Acknowledged handoff before source completion; hold the gate until then

- **Status:** Accepted.
- **Decision:** Mark the source complete only after success or broker acknowledgment of the retry/DLQ publication. On send failure, retry the identical record without rerunning the handler and keep the jobId gate.
- **Consequences:** No lost work, but duplicate handoffs are possible after crashes. `handoffId` (hash of failed source and attempt) makes duplicates identifiable, not suppressed. Verified by the injected-send-failure case in `KafkaWorkerIT`.

![ADR 5: failed handoff publication retries the same record while retaining the source and gate; broker acknowledgment permits source completion and gate release.](docs/diagrams/adr-05-acknowledged-handoff.svg)

Handler capacity and source completion are separate. When a failed handler has
actually stopped, another job ID may use its permit, but the same-job successor
must wait for handoff acknowledgment. Repeating a failed send does not rerun the
handler or increment its attempt. A crash after publication but before source
commit can still duplicate the handoff (B06/B08/B09/B16).

### ADR 6: Independent main and retry topics, groups, and ordering

- **Status:** Accepted.
- **Decision:** Main uses `jobs.main.v1`/`job-main-v1`; retry uses `jobs.retry.v1`/`job-retry-v1`. Retry workers execute jobs directly and never re-enqueue to main. A new main execution may overlap an older retry for the same jobId.
- **Alternatives:** Cross-topic exclusion (needs shared state; future work).
- **Consequences:** Relaxed cross-topic ordering is explicit; handlers must tolerate concurrent duplicates.

![ADR 6: after A1 is handed to retry and its main gate is released, main A2 and retry A1 may execute at the same time.](docs/diagrams/adr-06-main-retry-overlap.svg)

The same key creates a lane in each topic, not a shared lock across topics.
The retry can become visible to its consumer before the main worker receives
the publication acknowledgment. Main A2 starts only after that acknowledgment
releases its gate; it need not wait for retry A1 to finish (B06/B07/B12).

### ADR 7: Retry topic is consumed by a separate worker deployment, not a second verticle in the main worker

- **Status:** Accepted. Alternative retained as a documented option.
- **Context:** The retry topic could be consumed either (a) by a separate worker process/deployment started with `WORKER_ROLE=retry`, or (b) by an additional retry verticle deployed inside the main worker process alongside the main verticles.
- **Decision:** Use (a). `WorkerMain` deploys exactly one consumer verticle and a separate execution pool selected by role; Compose runs `main-worker` and `retry-worker` as distinct services scaled independently.
- **Rationale:**
  - Retry traffic is slower and lower-concurrency by design (default concurrency 2, one start per second per pod); a separate process enforces that limit without competing for the main process's event loops, handler capacity, or `ProcessingWindow`.
  - Failure and restart isolation: a retry storm, slow handler, or crash does not stall or restart main intake, and vice versa.
  - Independent scaling and resource limits per role (main up to 128 handler slots with adaptive limiting).
  - Each process has its own `ProcessingWindow`, so retained-work bounds per role are not shared or contended.
- **Alternative (b), not implemented:** Fewer deployables and lower footprint for small installations. It would need a shared per-process capacity budget between the verticles, a decision about whether one `ProcessingWindow` is shared, and a guard against retry work starving main work. Because `KafkaWorker` is role-parameterized and owns its consumer, producer, window, and limiter, hosting both roles in one process would be an additive composition change, not a redesign. It would require a new ADR superseding this one and fresh B14–B20 evidence.
- **Consequences:** More deployables and configuration; two consumer groups to monitor. Matching partition numbers across the topics still imply no shared ownership (ADR 6).

![ADR 7: main and retry deployments have independent process budgets and replica counts, while replicas within each role share that role's consumer group.](docs/diagrams/adr-07-separate-deployments.svg)

All main replicas join `job-main-v1`; all retry replicas join `job-retry-v1`.
Each process owns its consumer, processing window, and execution budget. Scaling
retry replicas increases aggregate retry throughput without changing the main
budget. Both deployments still depend on shared Kafka infrastructure and may
call the same downstream targets (B07/B20).

### ADR 8: Bounded retained work with per-partition pause/resume

- **Status:** Accepted.
- **Decision:** `ProcessingWindow` caps retained records (1,000) and key/value bytes (16 MiB), reserving headroom for one fetch (two records/2 MiB). Intake pauses at the high watermark and resumes below 50% of both. Reservations release only after the source commit is acknowledged.
- **Alternatives:** Unbounded buffering; global ReadStream pause (stalls partitions that could progress).
- **Consequences:** Retained key/value accounting is bounded per process; a stuck handler can eventually pause all assigned partitions. B14 pressure and B11 rebalance tests exist, but review found that revoked-owner reservations can remain charged indefinitely; repeated-rebalance window recovery is not established by those tests.

![ADR 8: pause when either retained count or bytes reaches its high watermark; resume only when both fall below their low watermarks.](docs/diagrams/adr-08-processing-window.svg)

With the runtime defaults, reserving one fetch of headroom makes the pause
thresholds 998 records or 14 MiB, below the hard limits of 1,000 records and
16 MiB. Resume requires fewer than 499 records and less than 7 MiB. This
hysteresis prevents rapid pause/resume cycling. Queued, running, handoff-pending,
and completed-but-uncommitted records all retain their reservations; polling
continues while intake is paused (B14/B15). These byte counts cover retained
keys and values, not the JVM's entire memory footprint.

### ADR 9: Adaptive limiter for main; token bucket for retry

- **Status:** Accepted for the Spec 002 policy; Spec 007 core extension
  implemented and verified on its branch.
- **Decision:** Main concurrency adapts from five-second latency/failure windows (1–128). Retry uses fixed low concurrency and a one-start-per-second per-pod token bucket.
- **Consequences:** Limits pressure on downstream targets while allowing healthy main traffic to use more capacity. Controlled worker-level B07/B13 and Spec 007 pressure tests now pass; executed results are recorded in the [L06](docs/tasks/L06-backpressure-recovery.md#evaluation) and [S007](docs/tasks/S007-adaptive-external-pressure.md#evaluation) task records. Production client mapping remains caller-owned.
- **Spec 007 extension:** Registered handler adapters emit typed
  `UNAVAILABLE` or `TIMEOUT` events for REST/database outcomes. Explicit
  pressure can halve the main process limit once in the current window without
  the 20-completion floor. Recovery requires two healthy windows before adding
  permits one at a time. The runtime must not infer pressure from arbitrary
  exception or response text. Retry remains on its independent concurrency and
  token-bucket policy.

The diagram shows the **intended policy** from Spec 002 §§7–9. Concurrency limits
how many handlers run simultaneously; a start-rate limit controls how frequently
new handlers may begin. A runnable job is the head of its same-job lane with its
gate available under stable topic ownership.

![ADR 9 intended policy: main handlers require an adaptive concurrency permit; retry handlers require both a concurrency slot and a rate token. Each pod has an independent budget.](docs/diagrams/adr-09-worker-limits.svg)

**Main workers (B13).** The process-wide concurrency limit starts at 16 by default
and stays between 1 and 128. Evaluate five-second windows with at least 20
completed attempts, excluding validation and permanent errors:

- Halve the limit, rounding down and clamping to 1, when p95 handler latency
  exceeds the target (default one second), transient failures reach 10%, or
  throttling or timeouts occur.
- Add one permit, up to 128, when backlog exists and performance is healthy with
  p95 below the target; otherwise hold the limit.
- Insufficient samples hold the limit, except that an explicit throttle signal
  can trigger one decrease per window.

A decrease must stop new starts until usage allows; it must not cancel existing
handlers just to meet the smaller limit. Handler latency excludes queue wait.
Under Spec 007, explicit external pressure and expiry of the
worker handler deadline are additionally eligible without the sample floor.
After a decrease, the policy requires two qualifying healthy windows
before growth; any later pressure resets that recovery count.

**Retry workers (B07).** The defaults are two concurrent handlers and one start
per second per pod, with burst capacity one. Both concurrency and start rate are
configurable. Think of the token bucket as storing at most one permission to
start: a start consumes that permission, and idle time cannot accumulate a burst.
The current rate gate implements spacing between starts. A handler may begin only
when both a concurrency slot and rate permission are available. For example, if
handlers take ten seconds, the first can start at second 0 and the second around
second 1; a third must wait until one of them stops.

**Independent budgets and completion (B19).** Each pod has its own budget, so
three retry pods at the defaults can collectively start roughly three handlers
per second and run six simultaneously. Main and retry workers do not share
permits or same-job gates; the same jobId may run in both topics concurrently.
A timeout requests cancellation, but the handler keeps its permit until its
returned future settles and confirms that work has stopped. On failure, the
same-job gate and source record remain incomplete until the required retry/DLQ
handoff is acknowledged, even after the handler permit is released.

Learning check: if both retry slots are occupied, does a newly available token
allow a third handler to start? **No: both a free slot and a token are required.**

### ADR 10: Validate raw bytes first; route invalid input to a bounded DLQ

- **Status:** Accepted.
- **Decision:** Read raw bytes, validate with `EnvelopeValidator` (size, nesting, UUID/UTF-8, unknown fields, key/partition), and publish invalid input to the DLQ as a sanitized code plus a bounded sample.
- **Consequences:** Malformed data cannot trap deserialization or leak payloads; raw input is never logged.

![ADR 10: raw bytes undergo envelope and routing checks; valid jobs enter dispatch, while invalid records require a bounded DLQ publication and acknowledgment before source completion.](docs/diagrams/adr-10-input-validation.svg)

Byte deserialization lets validation handle malformed JSON rather than trapping
the consumer in a JSON deserializer. Invalid envelopes use sanitized codes,
source coordinates, hashes, and at most 256 sample bytes in the DLQ; valid jobs
rejected for routing preserve their identity and original job. Samples are DLQ
data, not log output. Neither branch permits a source commit before successful
handling or the required DLQ acknowledgment (B01/B05/B17).

### ADR 11: HTTP admission is a separate producer-only process

- **Status:** Accepted.
- **Context:** Existing HTTP clients need an adapter without changing workers
  into an HTTP execution service or sharing their constrained handler contexts.
- **Decision:** `HttpApiMain` runs a separate process/JVM with one
  `HttpAdmissionVerticle`, one bounded idempotent Kafka producer, and read-only
  readiness metadata. It never deploys a worker consumer, handler verticle, or
  `ProcessingWindow`. A `202` follows broker acknowledgment; an ambiguous
  timeout returns `503` without an application-level resend.
- **Alternatives:** Deploy HTTP beside the worker in one Vert.x process; call
  handlers synchronously from HTTP; expose a Kafka proxy; or add a durable
  admission database/outbox.
- **Consequences:** HTTP and worker failure/scaling domains remain independent,
  and worker permits cannot be consumed by HTTP traffic. Scaling API pods
  increases append capacity rather than worker throughput. The API has no
  durable status or deduplication state, so client retries can produce duplicate
  records and worker replay remains possible.

---

## 10. Quality requirements

| Scenario | Expected outcome | Evidence |
| --- | --- | --- |
| Newer record finishes before an older one in a partition | Commit stops at the first incomplete record | L02 tests (shuffled schedules) |
| Retry publication fails after handler failure | Handler not rerun; source uncommitted; gate held; recovers when publish succeeds | `KafkaWorkerIT` |
| Retained work reaches the high watermark | Partition pauses, polling continues, resumes below 50% | `ProcessingWindowTest`, `ProcessingWindowKafkaIT` |
| A consumer owns multiple partitions while handler calls use separate contexts | Per-job exclusion and safe partition commits remain with the consumer; shutdown drains before execution verticles stop | `consumerVerticleOwnsMultiplePartitionsAndDispatchesSafely`, `ExecutionVerticlePoolTest`; focused results in the [task record](docs/tasks/consumer-worker-verticles.md) |
| Malformed/oversized/wrong-partition input | Bounded DLQ record | `KafkaWorkerIT` |
| Broker restart with queued main work | Work processed after restart | Manual Compose check |
| Worker crash after success, before commit | Record replays; handler tolerates it | Simulated broker store only |
| Valid HTTP submission | Exact keyed canonical record is broker-acknowledged before `202` | `HttpAdmissionKafkaIT` |
| Broker acknowledgment remains ambiguous | `503`; no second application-level append; retry may duplicate | HTTP verticle controlled-future test |
| HTTP overload | `429` before an unbounded queue forms | `AdmissionLimiterTest`, HTTP saturation test |
| Slow/incomplete upload | `408` and admission capacity is released | bounded request-read timer in `HttpAdmissionVerticle` |
| External REST `503` or DB/REST timeout with no completed samples | Shared main limit halves once; running work remains accounted; recovery waits for two healthy windows | Spec 007 focused and broker-backed tests pass; see the S007 record |
| Generic failure text or unrelated HTTP/DB error | Does not lower capacity as external pressure | Spec 007 A13 focused negative cases pass |

---

## 11. Risks and technical debt

| Area | Status |
| --- | --- |
| Rebalance ownership and stale-callback behavior in the live worker | `KafkaWorkerIT` covers moved-owner replay/stale handlers; `KafkaWorkerCooperativeIT` covers retained-lane continuity for both roles. Full lifecycle gaps remain in Spec 005 C06–C11 |
| B15: out-of-order completion across independent Kafka partitions at worker level | `mainWorkerCommitsIndependentPartitionWhileEarlierOffsetIsRunning` covers independent progress; offset gaps and prefix ordering also have tracker unit tests |
| B07/B13: controlled runtime limiter and retry-rate behavior | Worker-level rate/concurrency and adaptive-window tests pass; retired-owner permit accounting remains C10 work |
| Spec 007: typed external-service pressure | Core signal, limiter, worker, configuration, and bounded metric path implemented; `clean verify` passed 182 unit and 27 broker-backed tests. Production client wiring remains caller-owned |
| B08: all handler failures exhaust remainingAttempts before DLQ | `handlerFailuresConsumeRemainingBudgetBeforeDlq`; see [R01](docs/tasks/R01-remaining-attempts.md) for current evidence |
| B09/B20: replay after real worker process loss | Covered by `KafkaWorkerCrashIT` (child JVM SIGKILLed mid-handler; source uncommitted; replacement replays once and commits). Compose-level kill demo not run |
| B19: confirmed and unconfirmed handler cancellation | Worker timeout, unconfirmed cancellation, and shutdown-wait tests pass; forced Kubernetes grace remains pending |
| Broker outage (client behavior) | Three-second broker-pause/recovery test passes; historical Compose evidence covers restart. Full outage-boundary matrix and replicated availability are unproven |
| Kubernetes and seeded chaos | No fixture/campaign delivered by C12; see the [C01–C15 ledger](docs/CHAOS.md#acceptance-ledger) |
| Retention expiry of unprocessed records | Documented risk; monitoring not implemented |
| Fresh-session learning exercise | L03 handoff prepared; resumption pending |
| HTTP authentication and TLS | Deferred deployment concern; Compose binding is local-only and not a public security boundary |
| HTTP durable idempotency | No durable store/outbox; a repeated stable request can create another physical Kafka record |

The older “unverified” entries above are superseded by the
[C12 clean regression evidence](docs/tasks/evidence/C12-cooperative-sticky-validation.txt):
127 unit and 20 Kafka integration tests passed on the recorded working tree.
Historical L06 evidence remains in the [L06 task record](docs/tasks/L06-backpressure-recovery.md).
Passing these cases does not close the wider Spec 003/005 requirements. The
[GitHub Actions workflow](.github/workflows/maven.yml) on this branch runs
`mvn verify` and uploads unit and integration test reports; the final CI result
for this branch and required-check merge enforcement have not been verified here.

---

## 12. Glossary

| Term | Meaning |
| --- | --- |
| jobId | Serialization lane and Kafka key |
| executionId | Identifies one logical invocation; stable across retries and replays |
| handoff | Publication of a retry or DLQ record that must be broker-acknowledged before the source completes |
| gate | Per-jobId lock inside a topic's dispatcher |
| safe prefix | Contiguous run of completed delivered records eligible for offset commit |
| processing window | Process-scoped bound on retained records/bytes |
| DLQ | `jobs.dlq.v1`, for exhausted handler failures or invalid input |
| HTTP admission verticle | Producer-only event-loop owner that validates and acknowledges HTTP requests; it is not a worker execution slot |

Learning check: if A1 has stopped but its retry publication fails, can A2 start?
**No. Handler capacity is free, but Job A's gate remains held.**
