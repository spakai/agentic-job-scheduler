# Task HTTPPERF20000: HTTP admission over a 20,000-record backlog

Status: implementation ready; full performance matrix not run

## Scope and plan

- Requirement / issue: measure HTTP admission after the Kafka queue already
  contains 20,000 records.
- Spec 004 acceptance IDs: P02 and P03.
- Base commit and branch: `feature/http-performance-backlog`, based on merged
  `main` containing the direct-Kafka P03 evidence.
- Authorized scope: paced HTTP load generation, `run-performance-20000.sh`,
  producer option tests, Spec 004, and the root performance demo guide.
- Expected behavior and invariant: direct preload completes before the first
  HTTP request; every HTTP sample acknowledges 20,000 jobs at the selected
  offered rate; workers start after the direct preload and before the first
  HTTP request; all 40,000 terminal outcomes and zero final lag are reconciled.
- Files/components expected to change: `SampleProducerMain`,
  `SampleProducerMainTest`, the performance runner, Spec 004, and
  `demo_performance_tests.md`, with a scenario image and producer/consumer
  timeline graphs.
- Steps and validation: focused producer tests, full unit tests, package,
  Compose preflight, then three independent samples at each of 50/100/200 TPS.
- Non-goals: no production-capacity claim, retry/DLQ performance, global
  ordering, durable deduplication, exactly-once effects, or external-effect
  fencing.

## Tools and boundaries

- Tool, purpose, repository/environment scope: Maven, Java HTTP client, local
  Docker Compose Kafka broker and HTTP admission role.
- Read/write operations needed: producer load logic/tests, performance runner,
  performance specification, guide, and run evidence.
- Environment constraints: full 20,000-request HTTP runs require the Docker
  daemon, broker, and ready admission API. Local results remain single-broker
  evidence.
- Evidence of enforced restrictions: normal capacity samples reject no requests;
  429/503/timeout outcomes fail the run and are not automatically retried.

## Progress and decisions

2026-12-01: Planned three independent samples at each 50, 100, and 200 TPS.
The first target is conservative relative to the prior local direct-Kafka
admission rate of approximately 115 records/second. The highest target remains
below the HTTP API's default 1,000 in-flight publication bound.

2026-12-01: Added paced asynchronous HTTP generation with `--http-tps`. The
load generator bounds client in-flight requests, validates every 202 response,
reports achieved TPS, maximum in-flight, p50/p95/p99 acknowledgment latency,
and outcome counts, and fails after reporting any incomplete or rejected phase.

2026-12-01: Updated the performance runner to preload 20,000 records through
direct Kafka, wait for HTTP readiness, start the main workers, and then submit
another 20,000 through `POST /v1/jobs` while workers consume the preload.

## Evaluation

| Check | Commit | Command or workflow | Result | Evidence |
| --- | --- | --- | --- | --- |
| Paced HTTP options and percentiles | working tree | `mvn -B -ntp -Dtest=SampleProducerMainTest test` | passed: 12 tests | `target/surefire-reports/` |
| Full unit suite | working tree | `mvn -B -ntp clean test` | passed: 186 tests | `target/surefire-reports/` |
| Package | working tree | `mvn -B -ntp package` | passed | `target/agentic-job-scheduler-0.1.0-SNAPSHOT.jar` |
| Compose configuration | working tree | `docker compose config --quiet` | passed | command output empty |
| Paced HTTP smoke | working tree | 20 requests at 10 TPS through Compose HTTP admission | passed: 20 `202`, achieved 10.400 TPS, max in-flight 6, ack p50/p95/p99 12/240/272 ms | `/tmp/PERFHTTP-smoke.log` (temporary local evidence) |
| Diagram generation | working tree | `python3 scripts/generate-performance-timeline-graphs.py docs/tasks/evidence docs/diagrams` | passed: measured and planned SVGs generated | [recorded timeline](../diagrams/performance-recorded-timeline.svg), [planned HTTP timeline](../diagrams/performance-http-planned-timeline.svg) |
| 50 TPS live sample | working tree | `PERF_HTTP_TPS=50 bash scripts/run-performance-20000.sh` | not run | none |
| 100 TPS live sample | working tree | `PERF_HTTP_TPS=100 bash scripts/run-performance-20000.sh` | not run | none |
| 200 TPS live sample | working tree | `PERF_HTTP_TPS=200 bash scripts/run-performance-20000.sh` | not run | none |

## Failure analysis and correction

No live HTTP performance run has been attempted in this task. A normal sample
will be classified as failed if achieved admission is incomplete, any response
is not an internally consistent `202`, any 429/503/timeout is observed, or final
consumer-group lag is nonzero.

## Handoff and review

- Latest verified commit and working-tree changes: implementation is in the
  worktree; no full 40,000-job run has been committed.
- Completed steps: TPS planning, paced producer, option/latency tests, runner
  staging, and documentation updates.
- Next concrete step: run the nine broker-backed samples.
- Open risks/decisions and owner: local one-broker throughput may identify a
  lower sustainable HTTP step; do not reclassify a failed 100/200 TPS sample as
  passing without an evidence update.
- Reviewer findings and disposition: pending.
- PR / final outcome: pending.

## Learning check

- What invariant did this task establish? HTTP admission must remain a
  broker-acknowledged ingress boundary even when 20,000 records are already
  queued; admission timing and worker completion remain separate.
- What failure would invalidate the claim? Missing 202 outcomes, any automatic
  retry that can duplicate an ambiguous append, or delaying worker startup
  until after the HTTP phase completes.
- Which artifact proves what actually happened? The HTTP producer summary proves
  offered/achieved TPS and response outcomes; handler run IDs and Kafka group
  offsets prove eventual terminal settlement.
