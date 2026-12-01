# Task PERF20000: Twenty-thousand-record Kafka performance run

Status: complete for Spec 004 P03 scenario; not an approved performance baseline

## Scope and plan

- Requirement / issue: Measure how long two main workers take to drain 20,000
  Kafka records with conservative initial concurrency.
- Spec 004 acceptance IDs: P03 and supporting evidence for P01, P04, and P12.
- Base commit and branch: `docs/main-worker-initial-concurrency`; base commit
  `c8572d5`, with local harness and unrelated user changes present.
- Authorized scope: 20,000-record direct-Kafka load generation, one controlled
  Compose performance runner, focused producer tests, and evidence.
- Expected behavior and invariant: all 20,000 records are acknowledged before
  workers start; each main worker starts with concurrency 1 and retains at
  most 20 records; every expected job reaches a terminal state; the main
  consumer group reaches zero lag.
- Files/components changed for this scenario:
  `SampleProducerMain`, `SampleProducerMainTest`,
  `scripts/run-performance-20000.sh`, and this record/evidence.
- Steps and validation: Maven unit tests and package, Compose preflight, preload
  20,000 records with workers stopped, start two workers, observe settlement
  and lag, and record queue-drain/end-to-end durations.
- Non-goals: no retry/DLQ load, HTTP admission comparison, production-capacity
  claim, global ordering, durable deduplication, exactly-once effects, or
  external-effect fencing.

## Tools and boundaries

- Tool, purpose, repository/environment scope: local Maven and Docker Compose
  with the repository's single KRaft Kafka broker.
- Read/write operations needed: producer harness, tests, performance script,
  worker logs, Kafka group offsets, and task evidence.
- Environment constraints: one local broker, replication factor 1, 7.6 GiB
  host memory, 12 logical processors, Docker 29.3.1, and WSL2 Linux. This is a
  local scenario, not a production-like baseline.
- Evidence of enforced restrictions: direct Kafka only; bounded metric-label
  policy unchanged; no payload or credential content copied into the report.

## Progress and decisions

2026-12-01: Expanded the sample producer from its 1,200-record demo limit to a
20,000-record performance option and added focused boundary tests.

2026-12-01: Added `scripts/run-performance-20000.sh`. The runner stops the main
workers while loading Kafka, applies initial concurrency 1 and retained-record
limit 20, starts both workers, and waits for 20,000 matching observations plus
zero consumer-group lag.

2026-12-01: The first live attempt accepted all 20,000 records but the runner
exited on its first empty polling observation because `pipefail` propagated
`grep` status 1. This was a harness error, not worker failure. The polling
pipeline was corrected to allow an empty observation and resume mode was used
to observe the already-loaded run without publishing a second batch.

2026-12-01: The resumed P03 run completed:

- Queue drain: 523.627 seconds (8 minutes 43.627 seconds).
- End-to-end: 697.627 seconds (11 minutes 37.627 seconds).
- Admission before workers started: 174.000 seconds
  (about 114.94 acknowledged records/second).
- Settlement: about 38.20 records/second over queue drain.
- 20,000 handler observations, 20,000 unique load sequences, and zero replay
  duplicate observations.
- Peak active handlers: 18 on pod A and 18 on pod B.
- Both adaptive limits reached 18 from an initial value of 1.
- Final lag: zero on all 12 partitions.
- Mean adaptive-window p95 handler latency: 97.8 ms on pod A and 99.8 ms on pod
  B; maximum observed window p95 values were 116 ms and 110 ms.

## Evaluation

| Check | Commit | Command or workflow | Result | Evidence |
| --- | --- | --- | --- | --- |
| Unit tests | `c8572d5` + working tree | `mvn -B -ntp test` | passed: 185 tests, 0 failures/errors/skips | `target/surefire-reports/` |
| Library package | `c8572d5` + working tree | `mvn -B -ntp package` | passed | `target/agentic-job-scheduler-0.1.0-SNAPSHOT.jar` |
| Compose configuration | `c8572d5` + working tree | `docker compose config --quiet` | passed | command output empty |
| Docker availability | current environment | `docker version` / `docker compose version` | available: client/server 29.3.1, Compose 5.1.1 | no separate artifact |
| Initial attempt / harness correction | `c8572d5` + working tree | `scripts/run-performance-20000.sh` | 20,000 accepted; observer exited on first empty grep poll | [producer](evidence/PERF20000-producer.log), this failure analysis |
| 20,000 live records | `c8572d5` + working tree | `PERF_RESUME=true PERF_RUN_ID=perf-20000-20261201T014506Z-20022 scripts/run-performance-20000.sh` | passed P03 for this run | [summary](evidence/PERF20000-summary.txt) |
| Handler settlement | current working run | unique matching `demoRunId` logs | passed: 20,000 unique sequences, 0 duplicate lines | [handler log](evidence/PERF20000-handler.log) |
| Worker configuration and adaptation | current working run | startup and adaptive-window logs | passed: initial 1/1, final limit and peak active 18/18 | [pod A](evidence/PERF20000-main-pod-a.log), [pod B](evidence/PERF20000-main-pod-b.log) |
| Partition distribution | current working run | producer/handler sequence evidence | passed: all 12 partitions observed, 20,000 total | [producer](evidence/PERF20000-producer.log), [summary](evidence/PERF20000-summary.txt) |
| Final offsets | current working run | `kafka-consumer-groups.sh --describe --group job-main-v1` | passed: lag 0 on all 12 partitions | [group offsets](evidence/PERF20000-group-offsets.txt) |
| Repeatability baseline | current | three independent like-for-like runs | not run; this is one scenario sample | this record |
| Resource time series | current | CPU, RSS, GC, and event-loop sampling | not captured; resource regression claims are not made | environment manifest only: [environment](evidence/PERF20000-environment.txt) |

## Failure analysis and correction

- Observed failure and reproduction: the first performance command exited
  immediately after starting workers, even though Kafka accepted all 20,000
  records and the workers had begun processing.
- Classification: tool/harness use.
- Root cause supported by evidence: `set -o pipefail` caused the empty
  first-poll `grep` to fail its assignment command.
- Harness correction: the match and lag polling pipelines now explicitly
  tolerate no observations yet; resume mode observes an existing accepted queue
  without creating duplicate load.
- Rerun and remaining uncertainty: the already-loaded run was observed through
  terminal completion. Only one measured run exists, so Spec 004's three-run
  baseline and resource-regression evidence remain open.

## Handoff and review

- Latest verified commit: `c8572d5`; changes and evidence are currently in the
  worktree.
- Completed steps: 20,000-record producer mode, focused tests, live P03 run,
  zero-lag verification, and demo-style evidence record.
- Next concrete step: review the harness/evidence diff, then run two additional
  independent samples before approving a Spec 004 baseline.
- Open risks/decisions and owner: local single-broker results are not portable
  to CI or production-like hardware; operator must decide blocking versus
  scheduled regression campaigns.
- Reviewer findings and disposition: pending review.
- PR / final outcome: uncommitted work; no push or PR requested.

## Learning check

- What invariant did this task establish? With 20,000 records queued, two
  main workers can start at one permit and a 20-record retained window, adapt
  within the existing limit policy, complete all logical jobs, and commit to
  zero lag without exceeding observed per-process active limits.
- What failure would invalidate the claim? Missing unique job observations,
  either worker starting above 1, final lag on any partition, active handlers
  above the current adaptive limit, or inability to reconcile all 20,000
  acknowledgments.
- Which artifact proves what actually happened? The handler log proves run-tagged
  settlement observations, Kafka's consumer-group description proves final
  completed-prefix offsets, and the summary records the two measured durations.
