# Spec 009: Helm and Kubernetes role deployments

Status: **Draft**

Project: `agentic-job-scheduler`

Date: 2026-12-03

Depends on: [Spec 002](002-kafka-job-scheduling.md) and
[Spec 006](006-http-admission-api.md)

## 1. Purpose

Package the existing application image in a Helm chart that separates HTTP
admission from Kafka consumption through Kubernetes configuration. The chart
uses the same immutable image for every role, but selects a different Java
entry point for each Deployment.

The default topology is two HTTP frontend pods and one main-worker pod. Main-
worker replicas are independently configurable and may be scaled above one.
Frontend replicas never consume Kafka. Worker replicas never start the HTTP
server or receive HTTP traffic.

The worker implementation, HTTP implementation, wire format, handler behavior,
and Kafka protocol are unchanged. This spec does not require application code
changes.

## 2. Scope and boundaries

### In scope

- One Helm chart for the HTTP frontend, main worker, and retry worker roles.
- Role selection through container command and arguments, not separate images.
- Two frontend replicas and one main-worker replica by default.
- Independently configurable and manually scalable Deployment replica counts.
- A ClusterIP Service and optional Ingress only for the HTTP frontend.
- Role-specific environment variables, probes, shutdown settings, and security
  context.
- Configuration templates for Kafka connectivity and topic partitions.
- Helm rendering, schema, and install validation.
- Deployment documentation describing the operational limits of this
  packaging increment.

### Non-goals

- No Java, Vert.x, Kafka client, handler, envelope, or consumer behavior change.
- No combined HTTP-and-consumer process mode.
- No HTTP port, health endpoint, Service, or Ingress for workers.
- No embedded Kafka broker. Kafka is an existing external dependency.
- No PostgreSQL, scheduling database, delayed-job facility, state topic, or
  RocksDB index.
- No automatic Kafka partition expansion or topic migration.
- No global job ordering, cluster-wide concurrency budget, durable
  deduplication, or external-effect fencing.
- No claim that a pod-local permit or retry rate is a cluster-wide limit.
- No TLS termination, authentication, authorization, network policy, or
  production ingress controller selection beyond chart extension points.
- No code-based worker readiness endpoint in this increment.

## 3. Role topology

```text
HTTP clients
    |
    v
Ingress (optional) -> frontend Service -> HTTP frontend Deployment (default: 2)
                                              |
                                              | publish only
                                              v
                                         jobs.main.v1
                                              |
                                              | consumer group job-main-v1
                                              v
                                      main-worker Deployment (default: 1)
                                              |
                                              | failure with retry budget
                                              v
                                         jobs.retry.v1
                                              |
                                              | consumer group job-retry-v1
                                              v
                                     retry-worker Deployment (default: 1)
```

The main and retry consumer groups remain independent as required by Spec 002.
They are separate Deployments because their topics, group IDs, rate limits,
capacity, and scaling decisions are independent. A chart installation therefore
has four pods by default: two frontend pods, one main worker, and one retry
worker. The retry worker may be disabled for a deliberately admission-only
experiment, but that configuration must be labeled incomplete for jobs that
need retry execution.

## 4. Single-image process selection

All role Deployments MUST use the same `image.repository`, `image.tag`, and
`image.pullPolicy` values. The chart MUST not build or select separate frontend
and worker images.

The frontend container command MUST explicitly select
`com.example.agenticjobscheduler.admission.HttpApiMain`:

```yaml
command: ["java"]
args:
  - "-cp"
  - "/app/app.jar:/app/dependency/*"
  - "com.example.agenticjobscheduler.admission.HttpApiMain"
```

The main and retry worker containers MUST explicitly select
`com.example.agenticjobscheduler.runtime.WorkerMain`:

```yaml
command: ["java"]
args:
  - "-cp"
  - "/app/app.jar:/app/dependency/*"
  - "com.example.agenticjobscheduler.runtime.WorkerMain"
```

The only process difference between a main worker and retry worker MUST be
`WORKER_ROLE=main` or `WORKER_ROLE=retry`. Selecting a process through a
second HTTP port, an environment flag interpreted by a shared `main`, or a
sidecar is out of scope.

The role checks MUST be explicit. Misconfiguration that selects an unknown
worker role must make the worker exit rather than silently start an HTTP
frontend or consume the wrong topic.

## 5. Helm configuration

The chart values are organized by role. Representative defaults are:

```yaml
image:
  repository: agentic-job-scheduler
  tag: latest
  pullPolicy: IfNotPresent

kafka:
  bootstrapServers: kafka:9092
  topicPartitions: 12

frontend:
  enabled: true
  replicaCount: 2
  service:
    type: ClusterIP
    port: 8080
  httpPort: 8080

mainWorker:
  enabled: true
  replicaCount: 1

retryWorker:
  enabled: true
  replicaCount: 1
```

`latest` is a development default only. A production release MUST pin an
immutable image tag or digest.

The chart MUST reject the following during rendering:

- a replica count that is not a non-negative integer;
- an enabled frontend, main worker, or retry worker with a replica count of
  zero when that configuration is intended to be healthy and active;
- an empty Kafka bootstrap address;
- a negative or non-integer topic partition count;
- a frontend HTTP port outside the valid TCP port range.

Kafka credentials or TLS material MUST be supplied through Kubernetes Secrets
or a documented external secret mechanism. They MUST NOT be committed in chart
defaults, rendered Notes, logs, or examples. This spec does not prescribe a
specific secret provider.

## 6. Workload resources

### 6.1 Frontend Deployment

The frontend Deployment:

- defaults to two replicas;
- selects `HttpApiMain`;
- exposes the configured container port;
- receives HTTP-specific environment variables including `HTTP_PORT`,
  `HTTP_MAX_IN_FLIGHT`, and `HTTP_ACK_DEADLINE_MILLIS`;
- receives only producer-relevant Kafka configuration;
- never sets `WORKER_ROLE`;
- never creates a Kafka consumer;
- uses `/health/live` for liveness and `/health/ready` for readiness;
- owns a ClusterIP Service targeting only frontend pods;
- may be exposed through an optional Ingress;
- has a termination grace period at least
  `HTTP_GRACEFUL_SHUTDOWN_MILLIS + 5 seconds`; and
- removes a terminating pod from Service endpoints while allowing already
  accepted requests to finish within the configured graceful shutdown.

The frontend Service MUST select frontend labels only. It MUST NOT select a
worker Deployment through broad application labels alone.

### 6.2 Main-worker Deployment

The main-worker Deployment:

- defaults to one replica;
- selects `WorkerMain`;
- sets `WORKER_ROLE=main`;
- exposes no container port, Service, or Ingress;
- contains one consumer process and therefore one Kafka consumer per pod;
- uses the existing main process-wide worker concurrency setting per pod;
- uses the existing shutdown drain and timeout behavior on SIGTERM; and
- sets a termination grace period of at least 40 seconds to contain the
  existing 35-second worker close budget plus process shutdown margin.

Scaling from one to `N` main-worker pods increases the number of members in
`job-main-v1`; it does not increase a pod's concurrency setting or guarantee
that every pod receives a partition.

### 6.3 Retry-worker Deployment

The retry-worker Deployment:

- defaults to one replica;
- selects `WorkerMain`;
- sets `WORKER_ROLE=retry`;
- exposes no container port, Service, or Ingress;
- belongs to `job-retry-v1`, never `job-main-v1`;
- retains the retry per-pod concurrency and token-bucket semantics; and
- may be scaled independently of the main worker.

Increasing retry replicas increases aggregate retry capacity, subject to topic
partition assignments and the existing per-pod rate limit.

### 6.4 Pods

All roles use:

- a non-root security context consistent with the image's `app` user;
- read-only root filesystems where compatible with the Java runtime;
- configurable requests and limits, with no hard-coded production sizing;
- explicit resource overrides per role;
- `preStop` hooks only if required to create a documented drain interval; and
- stable role labels used by Services and rollout tooling.

Startup and liveness checks for workers MUST NOT simulate an HTTP listener.
Because no worker health endpoint exists, the worker Deployment relies on
process exit, Kubernetes restart policy, logs, Kafka startup failure, and
external lag/consumer observations. A Kafka-aware worker probe requires a
separate code-changing spec.

## 7. Scaling and updates

Manual scaling is the required baseline:

```text
helm upgrade --set mainWorker.replicaCount=3
helm upgrade --set retryWorker.replicaCount=2
kubectl scale deployment/<release>-main-worker --replicas=3
```

The chart MAY expose optional HPA configuration for each role, disabled by
default. If enabled:

- a role's HPA target and replica bounds are role-specific;
- the chart MUST not render a static replica count that competes with the HPA;
- CPU- or memory-based HPA policies may be offered, but MUST be described as
  compute-pressure scaling rather than Kafka backlog guarantees; and
- Kafka-lag scaling is deferred until a metrics adapter and external metric
  contract are specified.

Rolling updates may overlap old and new worker pods in the same consumer group.
Kafka assignment changes can cause replay or rebalance, and are governed by the
existing Spec 002 completion and handoff rules. A rollout MUST NOT be described
as preventing duplicates or fencing an old external effect.

## 8. Operational observation

The Helm release MUST provide role names and labels sufficient to select logs
and pods independently:

- `<release>-frontend`
- `<release>-main-worker`
- `<release>-retry-worker`

At minimum, operators must be able to observe:

- frontend readiness and request/admission metrics;
- main and retry pod restarts;
- consumer-group lag and rebalance activity;
- worker active handlers, queue/window size, handoff failures, commit failures,
  and DLQ activity when those metrics are available; and
- oldest unprocessed record age before topic retention expires.

The chart MUST NOT expose the HTTP endpoint from worker pods merely to collect
metrics. A future worker metrics endpoint is a separate API and spec decision.

## 9. Requirements and acceptance criteria

| ID | Requirement | Acceptance evidence |
| --- | --- | --- |
| K01 | All roles use one image artifact. | Rendered manifests show identical `image` values for frontend, main-worker, and retry-worker containers. |
| K02 | Frontends are producer-only and default to two replicas. | The rendered frontend Deployment has `replicas: 2`, selects `HttpApiMain`, exposes the HTTP port, has no `WORKER_ROLE`, and its pods have no consumer log/startup path. |
| K03 | Main workers are consumer-only and default to one replica. | The rendered main-worker Deployment has `replicas: 1`, selects `WorkerMain`, sets `WORKER_ROLE=main`, exposes no port, and no Service selects it. |
| K04 | Main workers can scale independently. | Rendering with `mainWorker.replicaCount=3` changes only the intended worker replica count; frontend and retry counts remain unchanged. A manual scale changes group membership without any chart or image change. |
| K05 | Retry work remains operationally independent. | The rendered retry Deployment sets `WORKER_ROLE=retry`, uses a separate consumer group through `WorkerRole`, and has independent values for replicas, concurrency, and resources. |
| K06 | HTTP traffic reaches only frontend pods. | The Service selector matches frontend labels only; no worker has a Service or Ingress. |
| K07 | Frontend probes match the existing API. | The rendered liveness and readiness probes call `/health/live` and `/health/ready` on the configured HTTP port. |
| K08 | Workers do not pretend to be HTTP services. | Worker templates contain no HTTP port, HTTP probe, Service, or Ingress. |
| K09 | Shutdown budgets match existing runtimes. | Rendered frontend and worker `terminationGracePeriodSeconds` values exceed the configured application drain bounds by an explicit margin. |
| K10 | The chart validates configuration before install. | `helm lint` and schema/render tests accept defaults and representative overrides, and reject invalid ports, replica counts, bootstrap servers, and topic counts. |
| K11 | Secrets are not embedded. | Rendered defaults and examples contain no Kafka credentials or TLS private material; secret references remain Kubernetes Secret names or external-secret references. |
| K12 | No runtime code change is required. | The install uses only existing `WorkerMain` and `HttpApiMain` entry points; no source diff outside chart and directly related documentation is required by this spec. |
| K13 | Kafka completion semantics are unchanged. | Existing Spec 002 tests remain applicable, and chart documentation does not claim global exclusion, ordering across topics, durable deduplication, or effect fencing. |

## 10. Verification plan

### Static chart verification

Run:

```text
helm lint <chart-directory>
helm template test <chart-directory>
helm template test <chart-directory> \
  --set mainWorker.replicaCount=3 \
  --set frontend.replicaCount=2
```

Inspect or programmatically assert the rendered Deployment, Service, probe,
replica-count, image, entry-point, and environment fields required by K01-K11.
Record the exact chart path and Helm version.

### Cluster verification

With a reachable Kafka cluster and the required topics:

1. Install the chart with an externally built application image.
2. Confirm exactly two ready frontend pods and one ready main-worker pod under
   the requested default deployment.
3. Confirm the configured retry-worker count separately.
4. Submit a valid HTTP job and observe the main worker consume it.
5. Confirm each frontend pod accepts HTTP traffic and neither frontend log
   reports a Kafka consumer or handler start.
6. Confirm worker pods have no listening HTTP port and no Service endpoint.
7. Scale the main worker to two or more replicas and observe
   `job-main-v1` rebalance and partition ownership changes.
8. Terminate a worker pod with active work and verify the Spec 002 replay and
   offset guarantees at the observable boundaries; do not require exactly-once
   handler execution.

Docker-backed Kafka and Kubernetes cluster checks are separate from static
Helm checks. If a cluster or Kafka environment is unavailable, record that
limitation; do not report K02-K09 as cluster-verified.

## 11. Documentation deliverables

Implementation of this spec should add:

- the Helm chart and chart-level README;
- a values reference for frontend, main worker, retry worker, Kafka, resources,
  probes, image, Service, optional Ingress, and optional HPA settings;
- one copyable install/upgrade/scale example;
- an explicit no-code-change explanation for the two entry points;
- the single-image topology and role boundaries in
  [arch.md](../arch.md) after they are implemented; and
- validation results with exact commands and their outcomes.

## 12. Future decisions

- A Kafka-lag-driven autoscaler requires a metrics source, lag age semantics,
  partition-count-aware maximum, and scale-down/rebalance policy.
- Worker readiness or metrics endpoints require an application API and lifecycle
  contract.
- Separate frontend and worker image builds could reduce content copied into
  each image, but conflict with the single-image requirement of this spec and
  must be justified in a later packaging decision.
- Stateful worker identity, leader ownership, and partition pinning are not
  required. Kafka consumer-group assignment remains authoritative.
