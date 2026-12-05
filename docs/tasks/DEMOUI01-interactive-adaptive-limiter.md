# Task DEMOUI01: Interactive adaptive-limiter browser demo

Status: ready for review

## Scope and plan

- Requirement / issue: provide a localhost browser interface that starts
  controllable Kafka backlog and constant HTTP admission while selecting 2, 4,
  8, or 12 main-worker pods; Kafka remains fixed at 12 partitions.
- Spec 002 acceptance IDs: B02 (immediate processing), B04 (concurrent job
  IDs), B13 (adaptive limiter behavior), B14 (bounded retained work), B20
  (observable Compose flow without a state store).
- Base commit and branch: `e77677d`, `feature/interactive-adaptive-demo`.
- Authorized scope and unresolved decisions: local Docker Compose only;
  localhost Java/Vert.x controller, static browser UI, scalable main-worker
  Compose service, demo observation and documentation. No Kubernetes,
  cluster-wide limiter, state topic, deduplication, production auth, or
  external-effect fencing.
- Expected behavior and invariant: the selected number of main workers joins
  `job-main-v1`; the adaptive concurrency limit remains per process; records
  continue to execute once permits allow; the browser attributes each limiter
  transition to its pod and reports Kafka lag without presenting a coordinated
  global limit.
- Files/components expected to change: `compose.yaml`, demo scripts,
  `InteractiveDemo*` classes and tests, static UI resources, a controller
  launcher, and README/demo documentation.
- Steps and validation approach: replace the named workers with a scalable
  service; add validated host-side process orchestration; add direct-Kafka and
  paced-HTTP load; parse bounded worker/admission observations; expose a static
  localhost dashboard; unit-test validation/state parsing and run Maven plus a
  live Docker smoke check when available.
- Non-goals: changing partition counts, global rate/concurrency control,
  retry/DLQ visualization, persistent run history, arbitrary browser commands,
  or an internet-accessible control service.

## Tools and boundaries

- Tool, purpose, repository/environment scope, effective permissions: Git,
  Maven, Java 21, Bash, Docker Compose, and a localhost browser are used only
  inside this repository and its local demo project.
- Read/write operations needed: repository feature-branch files; local Docker
  Compose project state; Kafka demo records and committed demo offsets;
  worker/API logs. No source or target outside this repository is required.
- Environment constraints and recovery path: Docker daemon and Compose plugin
  must be available for live validation. At run start the controller deletes
  only the dedicated project's Kafka volume for repeatable attribution; Stop
  runs `down --remove-orphans` and retains that run's volume. Kafka group lag
  does not equal physical broker record count.
- Evidence of enforced restrictions, or explicitly unverified restrictions:
  controller bindings, input allow-lists, process argument construction,
  one-run guard, and fixed 12-partition settings will be covered by code/tests.

## Progress and decisions

- 2026-12-05: selected local Docker Compose as the deployment target. The UI
  will use a host-side controller because mounting the Docker socket inside an
  application container would unnecessarily expand demo privileges.
- 2026-12-05: pod choices are 2/4/8/12; partitions are fixed at 12. Run duration
  is configurable so paced HTTP traffic remains bounded and cancellable.
- 2026-12-05: direct-Kafka load represents pre-existing queue backlog; paced
  HTTP load represents constant external ingress. Their contribution and
  accepted/error outcomes remain separately visible.
- 2026-12-05: Compose now exposes one scalable `main-worker` service. Existing
  demos explicitly scale it to two replicas, except the isolated adaptive
  showcase which uses one replica.
- 2026-12-05: the localhost controller and static dashboard are implemented.
  A failed or cancelled command is surfaced in state, and only validated
  arguments enter `ProcessBuilder`; no shell command interpolation is used.

## Evaluation

| Check | Commit | Command or workflow | Result | Evidence |
| --- | --- | --- | --- | --- |
| Shell and Compose migration syntax | working tree | `bash -n scripts/run-demo-1200.sh scripts/run-demo-adaptive-limiter.sh scripts/run-performance-20000.sh scripts/run-interactive-demo.sh` | passed | command output |
| Browser JavaScript syntax | working tree | `node --check src/main/resources/interactive-demo/app.js` | passed | command output |
| Diff whitespace | working tree | `git diff --check` | passed | command output |
| Controller validation/parser unit tests | pending | `mvn -B -ntp test` | blocked: Maven unavailable; installation denied | no artifact |
| Library/package build | pending | `mvn -B -ntp package` | blocked: Maven unavailable; installation denied | no artifact |
| Live 4/8/12-pod dashboard smoke | pending | `bash scripts/run-interactive-demo.sh` | not run: Maven unavailable and Docker daemon/Compose not verified | no artifact |
| Fixed-partition negative case | pending | unit test submits unsupported pod/partition values | not run: Maven blocked | `InteractiveDemoRequestTest` source |

## Failure analysis and correction

- Observed failure and reproduction: `mvn` returned command-not-found. Both a
  system installation and SDKMAN-local installation required permission and
  were denied.
- Classification: environment.
- Root cause supported by evidence: Maven is absent from PATH and no repository
  `target/` or Maven wrapper is available.
- Code, instruction, or tool change: retained Maven as the documented required
  build tool; no dependency API was changed to avoid compilation.
- Rerun and remaining uncertainty: Java compilation, unit/package tests, and
  live Docker browser behavior remain unverified.

## Handoff and review

- Latest verified commit and working-tree changes: feature branch created from
  `e77677d`; implementation ready for review but not Maven/Docker verified.
- Completed steps: scalable Compose migration, controller, dashboard, parser
  tests, launcher, and guide.
- Next concrete step: run `mvn test`, `mvn package`, and a live browser/4-pod
  smoke run in an environment with Maven and Docker.
- Open risks/decisions and owner: live Docker evidence remains blocked;
  controller concurrency/process cleanup requires reviewer attention.
- Reviewer findings and disposition: pending.
- PR / final outcome: pending.

## Learning check

- What invariant did this task establish? Each Kafka consumer pod owns its own
  adaptive limit while the browser reports their observations independently.
- What failure would invalidate the claim? A browser aggregate is presented as
  a coordinated cluster limiter, or selected pods do not join the consumer group.
- Which artifact proves what actually happened? Controller state snapshots,
  worker limiter logs, Kafka group offsets, and focused tests.
