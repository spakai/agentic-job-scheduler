# 20,000-record Kafka performance demo

This demo measures how long two main workers take to drain a 20,000-record
Kafka backlog. It preloads every record before starting the workers, so
producer admission time is measured separately from worker queue-drain time.
The run begins each worker at one permit with a retained-record limit of 20 and
records how the adaptive limiter changes throughput while the backlog is
processed.

The scenario complements the
[direct-Kafka demo](demo_direct-kafka.md) and the
[adaptive limiter demo](demo_adaptive_limiter.md): the direct-Kafka guide
focuses on a 1,200-record concurrency illustration, while this performance
guide focuses on a larger queued workload and elapsed completion time.

## A. What is tested

The Spec 004 P03 profile performs the following sequence:

1. Build the application and stop the two main workers.
2. Acknowledge 20,000 valid jobs into `jobs.main.v1`.
3. Start `main-worker-a` and `main-worker-b`, each with initial concurrency 1.
4. Observe handler settlement, adaptive concurrency decisions, and Kafka lag.
5. Stop timing after all run-tagged jobs are observed and every partition has
   zero consumer-group lag.

| Item | Test value |
| --- | ---: |
| Kafka records | 20,000 |
| Main-topic partitions | 12 |
| Main-worker pods | 2 |
| Initial concurrency | 1 per pod |
| Retained records | 20 per pod |
| Handler hold | 100 ms |
| Admission transport | Direct Kafka |
| Random seed | 20,000 |

The run reports two different durations:

- `queueDrainMillis`: the time from the final Kafka acknowledgment until all
  20,000 jobs have settled and `jobs.main.v1` has zero lag.
- `endToEndMillis`: the time from the first production attempt until the same
  terminal condition.

The difference between those values is the producer-admission interval. This
separation answers the practical question "how long does it take the workers
to consume a queue of 20,000 requests?" without confusing it with producer
speed.

The run succeeds only when:

1. All 20,000 records are acknowledged.
2. Both workers start with concurrency 1.
3. All 20,000 unique load sequences are observed.
4. The two workers never exceed their current process limits.
5. All 12 Kafka partitions are represented in the load.
6. The main consumer group reaches lag zero before the configured deadline.

This is a controlled single-broker performance scenario. It is not a
production-capacity claim, global-ordering proof, durable deduplication test,
exactly-once guarantee, external-effect fence, or retry/DLQ load test. One
completed run is not an approved regression baseline; Spec 004 requires
multiple like-for-like samples before baseline comparison.

## B. Parameters and policy

The scenario follows the main profile in
[Spec 004](specs/004-performance-tests.md#p-main-main-worker-settlement) and
the worker behavior defined by [Spec 002](specs/002-kafka-job-scheduling.md).

| Parameter | Performance setting |
| --- | --- |
| Main worker A/B initial limit | 1 permit per pod |
| Limiter bounds | Existing worker bounds, normally 1–128 permits |
| Evaluation window | 5 seconds |
| Minimum sample count | 20 completed attempts |
| Healthy-latency increase | Add 1 permit when backlog exists and the qualifying window is healthy |
| Slow-latency trigger | p95 handler latency greater than 1,000 ms |
| Decrease rule | Halve, round down, with a minimum of 1 |
| Processing window | 20 retained records per pod |
| Handler timeout and failure profile | Existing main-worker defaults; all test jobs succeed |
| Kafka host port | Existing Compose setting |
| Maximum observation deadline | 1,800 seconds by default |

The workers may grow above the initial limit. The recorded run therefore checks
both the starting value and the adaptive decisions. A low initial concurrency
does not mean the total measured concurrency remains at one: the existing
healthy-window policy can increase a pod's permit limit while backlog exists.

The 100 ms handler hold is a controlled stand-in for downstream work. It avoids
claiming that the result represents any particular REST endpoint or database.
Queue wait remains distinct from handler latency.

### Why there are two main workers

Kafka assigns each main-topic partition to at most one member of the
`job-main-v1` consumer group at a time. Two workers demonstrate partitioned
consumption and aggregate progress without claiming global ordering. Different
job IDs may execute concurrently, while same-job sequencing remains constrained
within a topic under stable ownership.

### What the retained-record limit means

Each worker retains no more than its configured application processing-window
bound, including fetched, running, handoff-pending, and completed-but-uncommitted
records. The value 20 is intentionally much smaller than the 20,000-record
Kafka backlog. Most pending work therefore remains in Kafka instead of moving
into application memory.

The test observes correctness and elapsed settlement time. It does not relax
completed-prefix commit behavior, skip incomplete offsets, or enable synthetic
commits to reduce measured lag.

## C. Run the performance demo

From the repository root:

```sh
bash scripts/run-performance-20000.sh
```

The runner:

- builds the Compose images;
- stops the two main workers;
- starts the Kafka broker;
- acknowledges 20,000 records while workers are stopped;
- applies initial concurrency 1 and retained-record limit 20;
- starts both workers;
- polls run-tagged handler observations and consumer-group lag; and
- writes the report and logs under `docs/tasks/evidence/`.

The default observation deadline is 1,800 seconds. Override it when needed:

```sh
MAX_WAIT_SECONDS=2400 bash scripts/run-performance-20000.sh
```

If the application completed loading but the observer process was interrupted,
the existing accepted queue can be observed without publishing another load:

```sh
PERF_RESUME=true \
PERF_RUN_ID=<recorded-run-id> \
bash scripts/run-performance-20000.sh
```

Use resume only for the same accepted workload. It is not a request to
republish, reset offsets, or infer missing terminal evidence.

The runner uses the repository's regular Compose stack. It does not delete the
Kafka volume. Re-running intentionally creates a new run identifier, but
existing committed offsets and retained topic data remain part of the local
environment and must be recorded when comparing results.

## D. Recorded result

The recorded P03 run used:

- one Apache Kafka 3.8.0 broker;
- 12 logical processors;
- 7.6 GiB available memory;
- Docker 29.3.1 on WSL2 Linux;
- two main-worker pods;
- 100 ms handler delay; and
- the deterministic seed `20000`.

The workers processed the full Kafka backlog successfully:

| Evidence | Observation |
| --- | --- |
| Initial concurrency | Pod A 1; Pod B 1 |
| Retained-record limit | 20 per pod |
| Accepted records | 20,000 |
| Queue drain | 523.627 seconds, or 8 minutes 43.627 seconds |
| Producer admission | 174.000 seconds |
| End to end | 697.627 seconds, or 11 minutes 37.627 seconds |
| Settlement throughput | approximately 38.20 jobs/second during queue drain |
| Admission throughput | approximately 114.94 acknowledged records/second |
| Handler observations | 20,000 unique sequences |
| Replay duplicates | 0 observed |
| Peak active handlers | Pod A 18; Pod B 18 |
| Final adaptive limit | Pod A 18; Pod B 18 |
| Mean window p95 | Pod A 97.8 ms; Pod B 99.8 ms |
| Maximum window p95 | Pod A 116 ms; Pod B 110 ms |
| Final Kafka lag | 0 on all 12 partitions |

Both workers increased gradually from their initial one-permit setting while
the backlog remained present and handler p95 stayed below the one-second slow
threshold. The peak active count of 18 per pod was not a fixed initial setting;
it was the result of the recorded adaptive decisions.

The timing is representative only of this run and environment. A portable
baseline needs at least three independent runs with consistent environment
metadata, raw evidence, and medians. CPU, RSS, GC-pause, and event-loop
time-series data were not captured in this run, so no resource-regression claim
is made.

## E. Evidence

- [Performance specification](specs/004-performance-tests.md)
- [Task record](docs/tasks/PERF20000-twenty-thousand-record-performance.md)
- [Result summary](docs/tasks/evidence/PERF20000-summary.txt)
- [Environment manifest](docs/tasks/evidence/PERF20000-environment.txt)
- [Consumer-group offsets](docs/tasks/evidence/PERF20000-group-offsets.txt)
- [Producer log](docs/tasks/evidence/PERF20000-producer.log)
- [Run-tagged handler log](docs/tasks/evidence/PERF20000-handler.log)
- [Main worker A decisions](docs/tasks/evidence/PERF20000-main-pod-a.log)
- [Main worker B decisions](docs/tasks/evidence/PERF20000-main-pod-b.log)
- [Performance runner](scripts/run-performance-20000.sh)
