# Decision: Kafka Streams worker vs the Spec 002 Vert.x/Kafka worker

Status: decided for the KS01 spike scope — **keep the Spec 002 worker**
Date: 2026-12-07
Branch: `spike/ks01-kafka-streams-feasibility` (PR #61)
Related: [Spec 002](../../specs/002-kafka-job-scheduling.md),
[Spec 010](../../specs/010-kafka-streams-worker-feasibility.md),
[KS01](../tasks/KS01-kafka-streams-feasibility.md),
[KS01-S](../tasks/KS01-stateful-completion-spike.md)

## Decision

Do not replace the main/retry worker with Kafka Streams. Neither probe preserves
Spec 002 B04 and B05 together, and the one that preserves B04 only does so by
adding a durable scheduling state store that Spec 002 explicitly excludes.
Adoption would need a separate architecture decision and a Spec 002 amendment.

This is not a claim that Streams can never work. It is a claim that no tested
variant is a drop-in replacement. The probes are isolated and not wired into
`WorkerRuntime`.

## What was compared

| Option | Description | Code |
| --- | --- | --- |
| Spec 002 worker | Vert.x consumer, per-job gate, completed-prefix commit, retry/DLQ handoff before completion | existing runtime |
| Probe A | Streams processor; synchronous and immediate-return async variants | `KafkaStreamsWorkerProbe` |
| Probe B | Streams processor with logged persistent pending-work store, `exactly_once_v2` | `KafkaStreamsPendingWorkProbe` |

Both probes ran Kafka Streams 4.2.0 against a Kafka 3.8.0 Testcontainers broker.

## Acceptance comparison

"Observed" means a broker-backed test; "by reading" means code review only;
"untested" means no evidence either way. The Spec 002 column reflects the
spec's acceptance contract, not a fresh run of the worker suite.

| ID | Spec 002 requirement | Spec 002 worker | Probe A (stateless) | Probe B (stateful) |
| --- | --- | --- | --- | --- |
| B03 | Same jobId sequential | Required | Met by construction (serial) | Met by reading: per-job queue; not exercised under rebalance |
| B04 | Different IDs concurrent in one partition | Required | **Fails** (sync): second job waits for first. Observed | Met. Observed |
| B05 | Commit never passes an incomplete record | Required | **Fails** (async): offset commits while handler runs. Observed | **Fails**: offset advances past unfinished record. Observed |
| B06-B08 | Failure hands off to retry/DLQ before completion | Required | Not implemented | **Not implemented**: failure never settles; gate stays held |
| B09-B10 | Replay after crash allowed | Required | Untested | Partly: pending job restored after graceful close with state dir deleted. Abrupt death untested |
| B11 | Revocation blocks new dispatch, stale callbacks ignored | Required | Untested | **Not implemented**: no generation, no drain on close/revoke; restored owner and stale handler can both run |
| B12 | Main/retry overlap allowed | Required | Not implemented (main only) | Not implemented (main only) |
| B13 | Adaptive process-wide main limit | Required | Not implemented | **Falls short**: limit is per partition task, not process-wide; no adaptation |
| B14 | Bounded retained records/bytes, pause/resume intake | Required | Not implemented | **Falls short**: pending store unbounded; intake never paused |
| B15 | Out-of-order completion and gaps commit safely | Required | Fails with B05 | Fails with B05 |
| B16 | Failed handoff leaves source incomplete, handler not rerun | Required | Not implemented | Not implemented |
| B17 | Bounded DLQ for malformed input | Required | Not implemented | Validation throws; no DLQ route |
| B18 | Broker outage/restart preserves work within retention | Required | Untested | Untested |
| B19 | Unconfirmed cancellation keeps gate and record | Required | Not implemented | **Not implemented**: no timeout or cancellation |
| B20 | Compose demo without database/state store | Required | Untested | **Contradicts**: requires RocksDB store and changelog topic |

## Where the Streams approach falls short

1. **Offset ownership.** Streams commits source offsets on its own schedule. A
   handler that outlives `process()` is invisible to it. Probe B makes the work
   recoverable from the changelog but does not make the source offset a
   completed prefix. Spec 002 treats the source offset as the recovery
   record; Probe B moves that role to a state store.
2. **Concurrency model.** Streams parallelism is per task. Spec 002 needs a
   process-wide permit pool across partitions with an adaptive limit.
3. **State architecture.** Probe B adds RocksDB, a changelog topic, restore time,
   and local disk. Spec 002 and Spec 010 non-goals exclude these without an
   approved revision.
4. **Rebalance control.** Spec 002 invalidates stale callbacks per assignment
   generation. Streams task migration and state restoration provide no
   equivalent hook for external work already started.
5. **Exactly-once framing.** `exactly_once_v2` covers Kafka writes and offsets
   only. It gives no external-effect guarantee, and Probe B must not be read as
   one.
6. **Missing protocol pieces.** Failure settlement, retry/DLQ handoff,
   timeouts, cancellation, bounds, and the retry-topic role were not built.
   They are not shown to be impossible, only unproven and not free.

## What the probes do support

- Streams can run different jobs concurrently in one partition if the processor
  does not block, and pending work can be restored from a changelog after local
  state loss and graceful restart.
- A hybrid, with Streams doing stateless routing and the current worker keeping
  execution and completion, is untested. It would be topology simplification,
  not replacement, and needs its own offset-boundary analysis.

## Evidence

| Check | Result | Location |
| --- | --- | --- |
| `mvn -q -Dit.test='KafkaStreams*IT' verify` (2026-12-07) | `KafkaStreamsPendingWorkProbeIT` 2/2 passed; `KafkaStreamsWorkerProbeIT` broker container exited with code 99 at startup | `target/failsafe-reports/` |
| `mvn -q -Dit.test=KafkaStreamsWorkerProbeIT verify` (rerun alone) | 2/2 passed | `target/failsafe-reports/` |
| `git diff --check` | clean | n/a |

The earlier `mvn test`, `mvn package`, and full `mvn verify` results are in the
KS01-S task record, including an unrelated `KafkaWorkerCooperativeIT` timeout.
They were not re-run for this document.

## Not tested

Abrupt process death, failed handlers, revocation and reassignment, broker
outage, retry/DLQ behavior, independent main/retry scaling, and performance.

## Revisit if

A concrete reason justifies owning a durable completion protocol, and a
Spec 002 amendment defines how source offsets, state, retention, and rebalance
interact. Until then Spec 002 remains authoritative.
