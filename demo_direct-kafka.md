# 1,200-record direct-Kafka worker demo

This demo verifies the main Kafka worker with enough records to exceed the
demo's 250-record processing-window high watermark.

![Two-main-pod demo architecture](docs/diagrams/kafka-poll-event-loop-overview.png)

## A. What is tested

The demo checks the following observable behavior:

- The producer creates 1,200 distinct success jobs.
- Partition assignment is randomized across P0 through P11.
- The main worker handles all 1,200 jobs and writes an ISO timestamp for each
  successful execution.
- Load sequence fields are present from 1 through 1,200 and are unique.
- Every handler success completes normally with `remainingAttempts=1`.
- The main consumer group commits independently completed partition prefixes.
- P0 through P11 reach `LAG=0` in Kafka's consumer-group description.
- The handler remains in flight for a controlled delay, allowing concurrent
  executions to overlap across execution verticles.
- The log reports `peakActive` and a final
  `Load concurrency summary` for the successful load.
- The 100 ms handler hold allows overlap up to the configured main
  concurrency limit. The 1,200 run measured a live peak of 16 in-flight
  handlers; it did not and should not attempt 1,000 simultaneous handlers.
- The 1,200 records exercise retained backlog above the demo's 250-record window.
  They do not create 1,200 simultaneous handler executions: the worker's
  adaptive/start limits and execution verticle pool bound true concurrency.
- Processing continues while retained work exceeds the demo's 250-record
  window boundary. This run exercises backpressure behavior; it does not prove
  every individual pause/resume transition.

The demo does not claim durable deduplication, global ordering, or
external-effect fencing. It also does not test retry/DLQ behavior.

## B. Test parameters

| Parameter | Value |
| --- | --- |
| Main topic | `jobs.main.v1` |
| Consumer group | `job-main-v1` |
| Topic partitions | 12: P0-P11 |
| Records | 1,200 |
| Admission transport | `direct-kafka` by default; `http` optional |
| Records per partition | Randomized; total 1,200 |
| Partition assignment | Uniform random by deterministic seed |
| Publish order | Randomized naturally by partition assignment |
| Random seed | `DEMO_RANDOM_SEED=1200` by default |
| Producer key | Canonical `jobId` UTF-8 bytes |
| Partition routing | `toPositive(murmur2(key)) % 12` |
| Job type | `demo.echo` |
| Remaining attempts | 1 |
| Demo mode | `success` |
| Processing-window bound | 250 records or 16 MiB in demo |
| Main worker replicas | 2 named pods: A and B |
| Main worker A concurrency | `16` permits |
| Main worker B initial concurrency | Worker default: `16` permits |
| Combined initial concurrency | 32 permits across both pods by default; each can adapt |
| Execution verticles | `min(WORKER_CONCURRENCY, 4)` = 4 by default |
| Handler delay | `100` ms by default |
| Concurrency evidence | `peakActive` and final `Load concurrency summary` |
| Retry worker | Not deployed |

`WORKER_CONCURRENCY` is the maximum number of handler invocations that may be
active concurrently; it is not the number of execution verticles. The main
worker defaults to 16 handler permits. It deploys
`min(WORKER_CONCURRENCY, 4)` execution verticles, so the default main worker
uses four execution verticles and can have up to 16 asynchronous handler
invocations distributed across those verticles. Changing
`WORKER_CONCURRENCY` changes handler capacity; it changes the execution-verticle
count only up to the pool's cap of four.

The execution verticles are event-loop contexts, not dedicated worker threads.
An execution verticle may host several asynchronous handler invocations at the
same time. The graph's `peakActive=16` is a measured handler-invocation peak,
not a claim that 16 verticles or 16 worker threads were present.

## C. How to run

### 1. Start or rebuild the Compose demo

From the repository root:

```sh
docker compose --profile tools build
docker compose up -d
```

The main topic and retry topic default to 12 partitions. Kafka topic partition
counts cannot be changed safely on an existing persistent backlog: use the
existing topics consistently and do not publish a key with a mismatched
partition count.

### 2. Publish the 1,200-record load

The demo producer keeps one workload definition for both transports. Direct Kafka
is the default and sends the same canonical records through a Kafka producer:

```sh
docker compose --profile tools run --rm sample-producer \
  --load-1200 --transport direct-kafka
```

To change the in-flight handler hold:

```sh
DEMO_HANDLER_DELAY_MILLIS=250 \
  docker compose --profile tools run --rm sample-producer \
    --load-1200 --transport direct-kafka
```

The delay is encoded in each demo record and defaults to 100 ms.
The partition assignment is selected randomly for each of the 1,200 records
using a deterministic seed. Changing `DEMO_RANDOM_SEED` changes both
inter-partition arrival order and the resulting per-partition counts; it keeps
the total exactly 1,200.

To exercise the independent HTTP admission role instead, start the Compose
stack and select HTTP:

```sh
docker compose up -d
docker compose --profile tools run --rm sample-producer \
  --load-1200 --transport http
```

HTTP mode submits one canonical `POST /v1/jobs` request per demo record. It
includes stable `jobId` and `executionId` values, requires `202 Accepted`, and
does not retry an ambiguous or failed request. The same deterministic
partition-selection seed is used in both modes. Direct mode selects the Kafka
partition explicitly; HTTP mode selects a `jobId` that hashes to that partition,
so the API's keyed Kafka publication routes to the same partition.

Expected producer output for either transport includes:

```text
Load complete accepted=1200 ... topic=jobs.main.v1
partitionCounts={random counts, one value per P0-P11, sum=1200}
```

Each direct-Kafka publish is acknowledged by Kafka. Each HTTP admission is
reported accepted only after the HTTP service has received a matching Kafka
acknowledgment and returned `202`.

### Generate the graph automatically after completion

Run the complete demo and graph workflow:

```sh
./scripts/run-demo-1200.sh --transport direct-kafka
```

Run the identical demo through the HTTP admission interface with:

```sh
./scripts/run-demo-1200.sh --transport http
```

`--transport direct-kafka` is the default when the flag is omitted. The script
uses a unique `DEMO_RUN_ID`, publishes 1,200 success records, waits for 1,200
matching handler lines and zero main-group lag, and writes:

```text
docs/diagrams/demo1200-direct-kafka-concurrency.svg
docs/tasks/evidence/DEMO1200-concurrency-success-handler-log.txt
docs/tasks/evidence/DEMO1200-concurrency-summary.txt
```

It does not continue when processing never reaches the success criteria. Set
`DEMO_HANDLER_DELAY_MILLIS` to change the artificial handler hold.

### 3. Capture timestamped main-worker logs

```sh
docker compose logs main-worker | tee /tmp/demo-1200-main.log
```

Wait until processing settles, then count successful load executions:

```sh
grep 'loadMode=success' /tmp/demo-1200-main.log | wc -l
grep 'loadMode=success' /tmp/demo-1200-main.log |
  sed -n 's/.*loadSequence=\([0-9]*\).*/\1/p' |
  sort -n -u |
  wc -l
```

Both commands should report `1200`.

Verify that the same log reports overlapping execution:

```sh
grep 'Load concurrency summary' /tmp/demo-1200-main.log
```

The summary should report `loadCompleted=1200` and a `peakActive` greater than
1. The validated default run reported `peakActive=16`. This demonstrates
concurrent handler execution in verticle contexts; it does not claim that all
1,200 or 1,000 records ran simultaneously.

### Two-main-worker live run

The demo starts two main-worker replicas. The live run showed stable partition
ownership split across both Kafka consumers:

- Member `f2461a65`: P1, P3, P5, P7, P9, P11
- Member `1035a4a1`: P0, P2, P4, P6, P8, P10

The randomized live run used 1,200 unique sequences with partition counts
`105,100,94,98,108,90,88,122,98,103,97,97`. The main-only run used
`remainingAttempts=1`, so no retry worker was needed. Pod A had 16 permits and
observed peakActive 13; Pod B had 8 permits and observed peakActive 8.

The recorded graph used initial settings of 16 and 8. New runs read each
worker's initial setting from its startup log; the current default for worker B
is 16. The per-pod graph is generated from separate Docker logs and uses timestamps,
not global loadSequence values, as the X-axis. Each handler entry adds an in-flight
sample; the graph schedules an estimated completion 100 ms later and decrements
the actual event-counter active level. Each panel's vertical scale matches that
pod's initial setting or observed peak, and the red dashed line marks its
initial setting, not a runtime maximum. Replay
duplicates are removed before counting unique partition traffic.

Count successful executions per partition:

```sh
grep 'loadMode=success' /tmp/demo-1200-main.log |
  sed -n 's/.*partition=\([0-9]*\).*offset=.*/\1/p' |
  sort -n |
  uniq -c
```

The output should contain the actual randomized counts for P0-P11. With seed
1200, the Java `Random` distribution is `[105,100,94,98,108,90,88,122,98,103,97,97]`;
the 12 values sum to 1,200.

### 4. Verify Kafka committed offsets and lag

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group job-main-v1
```

Success requires:

- P0-P11 all appear in the description.
- `CURRENT-OFFSET=LOG-END-OFFSET` for every partition.
- `LAG=0` for every partition.

Existing persistent data can make initial offsets and log-end offsets
nonzero; this demo verifies that all newly published records are processed and
that lag reaches zero, not that offsets start at 0.

## D. Success criteria

The run passes only when all of these are true:

1. The selected transport reports `accepted=1200`.
2. It reports randomized record counts whose sum is 1,200.
3. The main worker logs 1,200 `loadMode=success` executions.
4. The success log contains 1,200 unique `loadSequence` values.
5. P0-P11 log counts sum to exactly 1,200.
6. Kafka reports lag 0 for P0-P11.
7. The handler reports `peakActive>1` and
   `Load concurrency summary loadCompleted=1200`.
8. With two main-worker replicas, both pods report unique success handlers and
   aggregate partition ownership covers P0-P11 exactly once.

## E. Recorded evidence

The validated live run from 2026-11-18 recorded:

- [Concurrency success summary](docs/tasks/evidence/DEMO1200-concurrency-summary.txt)
- [Timestamped handler log](docs/tasks/evidence/DEMO1200-concurrency-success-handler-log.txt)
- [Per-partition handler counts](docs/tasks/evidence/DEMO1200-concurrency-handler-partition-counts.txt)
- [Kafka consumer-group offsets](docs/tasks/evidence/DEMO1200-concurrency-group-offsets.txt)
- [Concurrency and partition graph](docs/diagrams/demo1200-concurrency.svg)
- [Two-main-worker live summary](docs/tasks/evidence/DEMO1200-two-main-summary.txt)
- [Fresh rerun per-pod graph](docs/diagrams/demo1200-direct-kafka-two-main-pods.svg)
- [Randomized seed-1200 live summary](docs/tasks/evidence/DEMO1200-randomized-summary.txt)
- [Randomized timestamped handler log](docs/tasks/evidence/DEMO1200-randomized-success-handler-log.txt)
- [Randomized Kafka group offsets](docs/tasks/evidence/DEMO1200-randomized-group-offsets.txt)
