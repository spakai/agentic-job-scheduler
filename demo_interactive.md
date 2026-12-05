# Interactive adaptive-limiter browser demo

This local demo combines a configurable Kafka backlog with paced HTTP admission
and lets you select 2, 4, 8, or 12 main-worker pods. Kafka remains fixed at 12
partitions. It is intended for a local presentation, not a production control
plane.

## Start

Requirements: Java 21, Maven, Docker, and the Compose plugin.

```sh
bash scripts/run-interactive-demo.sh
```

Open <http://127.0.0.1:8081>.

The launcher builds the application JAR and starts a localhost-only controller.
The controller runs an isolated Compose project named
`interactive-adaptive-demo`; it invokes only fixed, allow-listed Docker Compose
and Kafka commands. The browser cannot supply arbitrary process commands.

## Controls

| Input | Allowed values | Meaning |
| --- | --- | --- |
| Initial Kafka records | 0–20,000 | Direct-Kafka backlog seeded before workers start |
| HTTP requests/second | 0–1,000 | Constant paced `POST /v1/jobs` admissions |
| Duration | 5–600 seconds | Bounds the HTTP load |
| Main-worker pods | 2, 4, 8, 12 | Replicas joining `job-main-v1` |
| Handler delay | 0–5,000 ms | Controlled stand-in for downstream work |
| Partitions | 12, fixed | Spec 002 demo topology |

At least one load source must be positive. HTTP rate multiplied by duration may
not exceed 20,000 requests. Each run starts by deleting only the dedicated
Compose project's named Kafka volume, so the configured backlog is attributable
to the selected run. Stop/down retains the volume after the run.

## What the browser shows

- overall and per-partition `job-main-v1` lag;
- running and reporting main-worker pods;
- direct-Kafka records seeded;
- HTTP accepted requests, active requests, and errors;
- each pod's current adaptive limit, p95 handler latency, active handlers,
  retained records, completed progress, and latest decision reason.

Use a handler delay above 1,000 ms to demonstrate repeated limit decreases. Use
500 ms for healthy recovery, but expect increases to be gradual because a
healthy five-second window adds at most one permit.

## Boundaries

The adaptive limit is **per pod**. The page deliberately does not add the
values and present the sum as a coordinated cluster-wide budget. Kafka owns
durable pending work through topic records and consumer offsets; this demo does
not add a state store or scheduling topic.

More than 12 main-worker pods would create consumers with no partition under
this 12-partition demo. Main and retry workers remain independent, and the
service makes no global-ordering, durable-deduplication, or external-effect
fencing claim. Queue depth shown here is consumer-group lag, not physical
broker record count.

## Stop and recover

Use **Stop and clean up** in the browser. It cancels the active load process
and runs:

```sh
docker compose --project-name interactive-adaptive-demo down --remove-orphans
```

To remove the dedicated project's retained Kafka volume explicitly:

```sh
docker compose --project-name interactive-adaptive-demo down \
  --volumes --remove-orphans
```

The next Start performs this volume reset automatically to avoid attributing
old records to a new browser run.
