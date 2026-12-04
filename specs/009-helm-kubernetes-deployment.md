# Spec 009: Helm and Kubernetes role deployments

Status: **Draft**

Project: `agentic-job-scheduler`

Date: 2026-12-03

Depends on: [Spec 002](002-kafka-job-scheduling.md) and
[Spec 006](006-http-admission-api.md)

## 1. Purpose

Package the existing application image in a Helm chart that supports two
optional deployment modes:

- **Option A — combined:** every frontend/main application pod runs both an
  HTTP frontend container and a main-worker consumer container.
- **Option B — split:** frontend pods expose HTTP, while separate main-worker
  pods only consume Kafka.

Option B is the default and produces two HTTP frontend pods plus one
main-worker pod. Main-worker replicas are independently configurable and may
be scaled above one. In Option B, frontend pods never consume Kafka and worker
pods never start the HTTP server or receive HTTP traffic.

In both modes, retry workers are a separate Deployment and consumer group. The
chart uses the same immutable image and existing Java entry points for every
role; it does not merge the HTTP and worker runtimes into one Java process.

The worker implementation, HTTP implementation, wire format, handler behavior,
and Kafka protocol are unchanged. This spec does not require application code
changes.

## 2. Scope and boundaries

### In scope

- One Helm chart for the HTTP frontend, main worker, and retry worker roles.
- Role selection through container command and arguments, not separate images.
- A selectable `combined` or `split` deployment mode.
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
- No single Java process combining HTTP and Kafka consumption. Combined mode
  uses two containers in each pod and retains separate processes.
- No HTTP port, health endpoint, Service, or Ingress for standalone workers in
  split mode.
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

### 3.1 Option B — split (default)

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
capacity, and scaling decisions are independent. Option B has four pods by
default: two frontend pods, one main worker, and one retry worker.

### 3.2 Option A — combined

```text
HTTP clients
    |
    v
Ingress (optional) -> frontend Service -> combined Deployment (default: 2)
                                            | Pod 1: HTTP + main consumer
                                            | Pod 2: HTTP + main consumer
                                            | ...
                                            |
                                            | worker container consumes main
                                            v
                                      jobs.main.v1 / job-main-v1
                                            |
                                            v
                                      jobs.retry.v1 / job-retry-v1
                                            |
                                            v
                                      retry-worker Deployment
```

Every combined Deployment replica contains one frontend container selecting
`HttpApiMain` and one worker container selecting `WorkerMain` with
`WORKER_ROLE=main`. Both containers use the same image but remain separate
processes. The Service targets only the frontend container's HTTP port in
combined pods.

Scaling combined pods scales HTTP admission and main-consumer membership
together. This is intentionally less independent than Option B; combined mode
does not produce one consumer per CPU or HTTP request, and it does not make
consumer concurrency a cluster-wide limit.

Retry workers remain separate in both modes so the slower retry consumer,
retry-specific rate limit, and `job-retry-v1` capacity can be scaled
independently. The retry worker may be disabled for a deliberately incomplete
deployment, but chart documentation must state that jobs requiring retry
execution will remain queued.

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
`WORKER_ROLE=main` or `WORKER_ROLE=retry`.

Combined mode MUST run the HTTP and worker commands as separate containers in
the same pod. Starting both Java entry points from a shell script in one
container, interpreting a shared process-role flag in a new `main`, or changing
existing application classes is out of scope.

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

deploymentMode: split

combined:
  replicaCount: 2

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

`deploymentMode=split` renders the frontend and main-worker Deployments.
`deploymentMode=combined` renders one multi-container combined Deployment and
does not render the split frontend or split main-worker Deployments. The retry
Deployment is unchanged by mode. Changing only `deploymentMode` must not
silently retain both topologies.

`latest` is a development default only. A production release MUST pin an
immutable image tag or digest.

The chart MUST reject the following during rendering:

- an unknown deployment mode;
- a replica count that is not a non-negative integer;
- `combined.replicaCount=0` while combined mode is enabled;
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

### 6.1 Combined Deployment

When `deploymentMode=combined`, the combined Deployment:

- defaults to two replicas;
- contains an `http` container selecting `HttpApiMain` and a `main-worker`
  container selecting `WorkerMain`;
- sets `WORKER_ROLE=main` only on the worker container;
- exposes the HTTP port only from the HTTP container;
- uses the frontend liveness and readiness endpoints on the HTTP container;
- has one main consumer per pod;
- receives HTTP and worker resources, configuration, and resource settings
  independently per container;
- is the only main-role workload targeted by the frontend Service; and
- has a termination grace period large enough for both the HTTP
  `HTTP_GRACEFUL_SHUTDOWN_MILLIS + 5 seconds` budget and the existing 35-second
  worker drain.

Kubernetes sends SIGTERM to each container during pod termination. The two
containers drain independently; successful HTTP drain does not imply worker
drain, and worker drain does not imply that in-flight HTTP publication has
completed.

Combined mode's Pod readiness is driven by the existing frontend readiness
probe. There is no worker readiness endpoint, so that probe does not assert
Kafka consumer readiness.

### 6.2 Split frontend Deployment

When `deploymentMode=split`, the frontend Deployment:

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

### 6.3 Split main-worker Deployment

When `deploymentMode=split`, the main-worker Deployment:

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

### 6.4 Retry-worker Deployment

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

### 6.5 Pods

All roles use:

- a non-root security context consistent with the image's `app` user;
- read-only root filesystems where compatible with the Java runtime;
- configurable requests and limits, with no hard-coded production sizing;
- explicit resource overrides per role;
- `preStop` hooks only if required to create a documented drain interval; and
- stable role labels used by Services and rollout tooling.

Startup and liveness checks for standalone and combined-mode worker containers
MUST NOT simulate an HTTP listener. Because no worker health endpoint exists,
worker containers rely on process exit, Kubernetes restart policy, logs, Kafka
startup failure, and external lag/consumer observations. A Kafka-aware worker
probe requires a separate code-changing spec.

## 7. Scaling and updates

Manual scaling is the required baseline:

```text
helm upgrade --set mainWorker.replicaCount=3
helm upgrade --set retryWorker.replicaCount=2
kubectl scale deployment/<release>-main-worker --replicas=3

# Option A
helm upgrade --set deploymentMode=combined \
  --set combined.replicaCount=3
kubectl scale deployment/<release>-combined --replicas=3
```

The chart MAY expose optional HPA configuration for each role, disabled by
default. If enabled:

- a role's HPA target and replica bounds are role-specific;
- the chart MUST not render a static replica count that competes with the HPA;
- CPU- or memory-based HPA policies may be offered, but MUST be described as
  compute-pressure scaling rather than Kafka backlog guarantees; and
- Kafka-lag scaling is deferred until a metrics adapter and external metric
  contract are specified.

In combined mode, HPA scaling must target the combined Deployment as a unit.
Frontend and main-consumer capacity cannot be scaled independently in that
mode. Option B must be selected when those capacities need different scaling
policies or resource limits.

Rolling updates may overlap old and new worker pods in the same consumer group.
Kafka assignment changes can cause replay or rebalance, and are governed by the
existing Spec 002 completion and handoff rules. A rollout MUST NOT be described
as preventing duplicates or fencing an old external effect.

## 8. Operational observation

The Helm release MUST provide role names and labels sufficient to select logs
and pods independently:

- `<release>-frontend`
- `<release>-combined`
- `<release>-main-worker`
- `<release>-retry-worker`

At minimum, operators must be able to observe:

- frontend readiness and request/admission metrics;
- main and retry pod restarts;
- consumer-group lag and rebalance activity;
- worker active handlers, queue/window size, handoff failures, commit failures,
  and DLQ activity when those metrics are available; and
- oldest unprocessed record age before topic retention expires.

The chart MUST NOT expose the HTTP endpoint from standalone worker pods merely
to collect metrics. A future worker metrics endpoint is a separate API and spec
decision.

## 9. Requirements and acceptance criteria

| ID | Requirement | Acceptance evidence |
| --- | --- | --- |
| K01 | All roles use one image artifact. | Rendered manifests show identical `image` values for frontend, main-worker, and retry-worker containers. |
| K02 | Option B is split and is the default. | Default rendering has separate two-replica frontend and one-replica main-worker Deployments and no combined Deployment. |
| K03 | Split frontends are producer-only. | The rendered split frontend Deployment selects `HttpApiMain`, exposes HTTP, has no `WORKER_ROLE`, and its pods have no consumer log/startup path. |
| K04 | Split main workers are consumer-only and independently scalable. | The rendered split main-worker Deployment has `replicas: 1`, selects `WorkerMain`, sets `WORKER_ROLE=main`, exposes no port, and no Service selects it. Rendering with `mainWorker.replicaCount=3` leaves frontend and retry counts unchanged. |
| K05 | Retry work remains operationally independent. | The rendered retry Deployment sets `WORKER_ROLE=retry`, uses a separate consumer group through `WorkerRole`, and has independent values for replicas, concurrency, and resources. |
| K06 | Option A colocates HTTP and main consumption without code changes. | Combined rendering has one Deployment whose replicas each contain separate `HttpApiMain` and `WorkerMain` containers using the same image; no split frontend or split main-worker Deployment is rendered. |
| K07 | HTTP traffic reaches only HTTP-capable pods and containers. | In split mode the Service selects frontend pods only and no standalone worker has a Service or Ingress. In combined mode the Service selects combined pods and targets the HTTP container port. |
| K08 | Frontend probes match the existing API. | The rendered split or combined HTTP container's liveness and readiness probes call `/health/live` and `/health/ready` on the configured port. |
| K09 | Standalone workers do not pretend to be HTTP services. | Standalone worker templates and combined worker containers contain no HTTP port or HTTP probe; standalone workers have no Service or Ingress. |
| K10 | Shutdown budgets match existing runtimes. | Rendered pod `terminationGracePeriodSeconds` values exceed all configured container drain bounds by an explicit margin. |
| K11 | The chart validates configuration before install. | `helm lint` and schema/render tests accept both modes and reject invalid modes, ports, replica counts, bootstrap servers, and topic counts. |
| K12 | Secrets are not embedded. | Rendered defaults and examples contain no Kafka credentials or TLS private material; secret references remain Kubernetes Secret names or external-secret references. |
| K13 | No runtime code change is required. | Both modes use only existing `WorkerMain` and `HttpApiMain` entry points; no application source diff is required by this spec. |
| K14 | Kafka completion semantics are unchanged. | Existing Spec 002 tests remain applicable, and chart documentation does not claim global exclusion, ordering across topics, durable deduplication, or effect fencing. |

## 10. Verification plan

### Static chart verification

Run:

```text
helm lint <chart-directory>
helm template test <chart-directory>
helm template test <chart-directory> \
  --set mainWorker.replicaCount=3 \
  --set frontend.replicaCount=2
helm template test <chart-directory> \
  --set deploymentMode=combined \
  --set combined.replicaCount=3
```

Inspect or programmatically assert the rendered Deployment, Service, probe,
replica-count, image, entry-point, mode exclusivity, and environment fields
required by K01-K14. Record the exact chart path and Helm version.

### Cluster verification

With a reachable Kafka cluster and the required topics:

1. Install the default split chart with an externally built application image.
2. Confirm exactly two ready frontend pods and one ready main-worker pod.
3. Confirm the configured retry-worker count separately.
4. Submit a valid HTTP job and observe the main worker consume it.
5. Confirm each split frontend pod accepts HTTP traffic and neither frontend
   container reports a Kafka consumer or handler start.
6. Confirm split worker pods have no listening HTTP port and no Service
   endpoint.
7. Scale the split main worker to two or more replicas and observe
   `job-main-v1` rebalance and partition ownership changes.
8. Upgrade to combined mode and confirm the split frontend and main-worker
   Deployments are absent.
9. Confirm each combined pod has both HTTP and main-worker containers, the
   Service reaches HTTP, and each pod joins `job-main-v1`.
10. Scale the combined Deployment and verify HTTP and consumer membership scale
    together.
11. Terminate a worker pod with active work and verify the Spec 002 replay and
   offset guarantees at the observable boundaries; do not require exactly-once
   handler execution.

Docker-backed Kafka and Kubernetes cluster checks are separate from static
Helm checks. If a cluster or Kafka environment is unavailable, record that
limitation; do not report mode behavior as cluster-verified.

## 11. Documentation deliverables

Implementation of this spec should add:

- the Helm chart and chart-level README;
- a values reference for frontend, main worker, retry worker, Kafka, resources,
  combined mode, probes, image, Service, optional Ingress, and optional HPA
  settings;
- one copyable install/upgrade/scale example;
- an explicit no-code-change explanation for the two entry points and the
  multi-container combined pod;
- both topology options, the single-image role boundaries, and the default
  mode in [arch.md](../arch.md) after they are implemented; and
- validation results with exact commands and their outcomes.

## 12. Future decisions

- A Kafka-lag-driven autoscaler requires a metrics source, lag age semantics,
  partition-count-aware maximum, and scale-down/rebalance policy.
- Worker readiness or metrics endpoints require an application API and lifecycle
  contract.
- Separate frontend and worker image builds could reduce content copied into
  each image, but conflict with the single-image requirement of this spec and
  must be justified in a later packaging decision.
- A single Java process that serves HTTP and consumes Kafka would require a
  runtime lifecycle, probe, and shutdown design distinct from this two-container
  specification.
- Stateful worker identity, leader ownership, and partition pinning are not
  required. Kafka consumer-group assignment remains authoritative.
