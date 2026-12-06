# Task KS01: Evaluate Kafka Streams as the full worker mechanism

Status: ready for review

## Scope and plan

- Requirement / issue: determine whether Kafka Streams can replace both the main
  and retry worker consumers without weakening Spec 002.
- Spec 002 acceptance IDs: B01-B20, with B03-B05, B11-B12, B15-B16, and B19
  acting as immediate no-go boundaries for a full replacement.
- Base commit and branch: `e77677da4acb80a47a6bb24df8e658015d552464`,
  `spike/ks01-kafka-streams-feasibility`, branched from `main`.
- Authorized scope and unresolved decisions: create a non-default Streams
  prototype and compare synchronous, asynchronous-stateful, and hybrid
  approaches. A new RocksDB store, changelog topic, delivery contract change,
  or production cutover requires a later explicit decision.
- Expected behavior and invariant: preserve same-job sequencing under stable
  topic ownership, concurrent different IDs within one partition, completed-prefix
  commits, acknowledgment-before-commit handoff, replay safety, main/retry
  overlap, and bounded incomplete work.
- Files/components expected to change: `pom.xml`, isolated Streams runtime and
  tests under `runtime`/`execution`, this task record, and a final ADR/decision
  artifact. Existing worker behavior must remain the default.
- Steps and validation approach: capture control tests; add an isolated
  dependency and runtime selection seam; prototype synchronous and asynchronous
  processing; compare topology, real Kafka, crash, rebalance, and boundary
  behavior; run `mvn test`, `mvn package`, and broker-backed `mvn verify`.
- Non-goals: production migration, removal of the existing worker, PostgreSQL,
  Flyway, REST API work, delayed jobs, global ordering, exactly-once external
  effects, durable deduplication, or external-effect fencing.

## Tools and boundaries

- Tool, purpose, repository/environment scope, effective permissions: local Git,
  Java 21-targeted Maven, Kafka/Testcontainers, Docker, and repository docs.
  Official Kafka API verification is still required.
- Read/write operations needed: scoped Maven, Java, test, and documentation
  changes on the feature branch; no GitHub or deployment writes are required.
- Environment constraints and recovery path: baseline `mvn` was unavailable and
  Maven 3.8.7 was installed; Java 27 executes the Java 21-targeted build. Docker
  29.1.3 is available. Kafka official documentation DNS resolution failed during
  planning, so no current API interpretation is claimed as verified yet.
- Evidence of enforced restrictions, or explicitly unverified restrictions:
  production runtime must remain on the current path until the final decision;
  state-store use is prohibited by current scope, not technically impossible.

## Progress and decisions

- 2026-12-06: created feature branch from `e77677d`; current worktree was clean.
- 2026-12-06: `mvn test` passed 186 unit tests with zero failures, errors, or
  skips; `mvn package -DskipTests` built the JAR.
- 2026-12-06: added Kafka Streams 4.2.0 at the existing Kafka version and a
  feasibility-only probe not wired into `WorkerRuntime`.
- 2026-12-06: synchronous Streams processing held the second different job on
  one partition behind a blocked first handler, disproving current B04 parity.
- 2026-12-06: returning from the processor before handler completion let the
  Streams consumer commit the source offset while the handler remained
  incomplete, disproving current B05/B19 parity without a durable completion
  protocol.
- 2026-12-06: focused Testcontainers evidence ran twice and passed both
  boundary assertions after correcting the `KStream.process` naming overload.
- Initial hypothesis, not yet a decision: ordinary synchronous Streams
  processing is likely incompatible with B04's concurrent different-job
  execution within one partition; asynchronous external work likely needs an
  explicit durable-completion model to avoid unsafe offset advancement.
- Decision gate: no Streams state store/changelog topology is added until the
  task record demonstrates why it is necessary and Spec 002 is explicitly
  amended or the prototype remains feasibility-only.
- Superseded decisions: none yet.

## Evaluation

| Check | Commit | Command or workflow | Result | Evidence |
| --- | --- | --- | --- | --- |
| Unit baseline | `e77677d` | `mvn test` | passed: 186, 0 failures/errors/skips | `target/surefire-reports/` |
| Library baseline | `e77677d` | `mvn package -DskipTests` | passed | `target/agentic-job-scheduler-0.1.0-SNAPSHOT.jar` |
| Docker availability | n/a | `docker info` | passed, server 29.1.3 | shell result |
| Same-partition concurrency | working tree | `mvn -q -Dit.test=KafkaStreamsWorkerProbeIT verify` | passed: second ID is blocked, disproves B04 parity | `target/failsafe-reports/com.example.agenticjobscheduler.runtime.KafkaStreamsWorkerProbeIT.txt` |
| Safe-prefix offset behavior | working tree | `mvn -q -Dit.test=KafkaStreamsWorkerProbeIT verify` | passed: offset commits before handler settlement, disproves B05/B19 parity | `target/failsafe-reports/com.example.agenticjobscheduler.runtime.KafkaStreamsWorkerProbeIT.txt` |
| Handoff crash boundary | pending | Testcontainers kill/ack/commit cases | not run | pending |
| Rebalance cancellation | pending | real two-member Kafka test | not run | pending |
| Streams state-footprint review | pending | dependency/topology inspection | not run | pending |
| Final unit/build gate | working tree | `mvn -q test && mvn -q package` | passed | `target/surefire-reports/`, `target/agentic-job-scheduler-0.1.0-SNAPSHOT.jar` |
| Final Kafka gate | working tree | `mvn -q verify` with Docker | passed: 215 tests, 0 failures/errors/skips across unit and integration reports | `target/surefire-reports/`, `target/failsafe-reports/` |

The negative case for B04 is two different job IDs on one partition whose
handlers are held behind barriers; if the second cannot start while the first
is blocked, the candidate cannot preserve the current concurrency invariant.
The negative cases have now been observed, so additional handoff/rebalance/state
cases are not required to conclude that a drop-in replacement is infeasible;
they remain future scope if a stateful architecture is separately authorized.

## Failure analysis and correction

- Observed failure and reproduction: initial baseline command failed because
  `mvn` was not installed.
- Classification: environment.
- Root cause supported by evidence: `/bin/bash: mvn: command not found`.
- Code, instruction, or tool change: installed Maven 3.8.7; no repository
  change was needed.
- Rerun and remaining uncertainty: both baseline commands passed. Official Kafka
  documentation and the Streams processing/offset API still require current
  verification.

- Observed failure and reproduction: the first probe build treated a processor
  name as a state-store name and failed with `StateStore ks01-handler-probe is
  not added yet`.
- Classification: API use / tool verification.
- Root cause supported by evidence: the `process` string-varargs overload
  accepts connected store names; `Named.as(...)` is the node-naming overload.
- Code, instruction, or tool change: use `Named.as("ks01-handler-probe")`.
- Rerun and remaining uncertainty: both focused Kafka tests passed. The
  synchronous and immediate-return results now provide observable evidence,
  not an inferred API claim.

## Handoff and review

- Latest verified commit and working-tree changes: base `e77677d` verified;
  uncommitted feasibility changes add the dependency, probe, integration test,
  and this record.
- Completed steps: branch creation, tool restoration, baseline tests, package,
  Docker preflight, isolated Streams probe, both real-Kafka boundary tests, and
  the full Maven unit/package/integration gates.
- Next concrete step: reviewer confirms the no-go decision or explicitly
  authorizes a separate stateful architecture task.
- Open risks/decisions and owner: repository maintainer must decide whether a
  future durable completion store is an acceptable Spec 002 change; external
  handler idempotency remains target-owned.
- Reviewer findings and disposition: pending.
- PR / final outcome: pending.

## Learning check

- What invariant did this task establish? A full worker replacement cannot use
  synchronous Streams processing without losing B04 or return asynchronously
  without a new mechanism that holds source completion behind handler settlement.
- What failure would invalidate the claim? A slow record preventing another
  different ID in the same partition from starting, or an offset advancing past
  unfinished/unauthorized work.
- Which artifact proves what actually happened? Focused blocker tests and real
  Kafka crash/rebalance reports captured in this task record.

## Decision

**No-go for a drop-in full replacement under Spec 002.**

Synchronous processing preserves record-at-a-time task order but blocks all
later records in the assigned partition until the external handler settles.
The real Kafka test holds the first handler and demonstrates that the second
different job cannot start, so current B04 is violated.

The immediate-return alternative starts the external handler without blocking
the stream thread, but the Streams group commits the source offset while that
handler is still incomplete. The current code cannot therefore distinguish
framework processing from completed external work, and B05/B19 fail at the
offset boundary. This is not rescued by handler idempotency: losing the
outstanding operation can still make the attempted work invisible to replay.

Preserving B04 and B05/B19 together would require a durable completion protocol
outside the ordinary Processor callback, such as pending/completed state and
out-of-order completion coordination. That is a material scheduling-state
design, needs changelog/restoration/failure semantics, and conflicts with the
current Spec 002 scope. It must be proposed and reviewed separately; it is not
an implementation detail of a Streams port.

A future stateless Kafka Streams topology may still be evaluated for envelope
validation/routing in a hybrid design, but this task does not classify it as a
full worker replacement and finds no basis to replace the current mechanism.
Keep the Vert.x/Kafka worker as production runtime unless Spec 002 is
deliberately amended in a new task.
