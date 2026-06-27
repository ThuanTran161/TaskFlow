<h1 align="center">TaskFlow</h1>

<p align="center">
  Distributed background jobs for Java 21, powered by Redis Streams.
</p>

<p align="center">
  <a href="https://github.com/ThuanTran161/TaskFlow/releases/tag/v0.1.0"><img src="Docs/badges/release.svg" alt="Release v0.1.0"></a>
  <a href="#java-client-and-handlers"><img src="Docs/badges/java.svg" alt="Java 21"></a>
  <a href="taskflow-server/pom.xml"><img src="Docs/badges/spring-boot.svg" alt="Spring Boot 4.2.1"></a>
  <a href="Docs/decisions/ADR-001-redis-streams.md"><img src="Docs/badges/redis.svg" alt="Redis 7.4 Streams"></a>
  <br>
  <a href="pom.xml"><img src="Docs/badges/maven.svg" alt="Maven 3.9"></a>
  <a href="compose.demo.yml"><img src="Docs/badges/docker.svg" alt="Docker Compose"></a>
  <a href="Docs/production.md#9-worker-tuning-and-traces"><img src="Docs/badges/tracing.svg" alt="Tracing OpenTelemetry"></a>
  <a href="Docs/production.md#2-authentication-and-isolation"><img src="Docs/badges/metrics.svg" alt="Metrics Prometheus"></a>
</p>

<p align="center">
  <a href="#run-the-recovery-demo">Run the demo</a> ·
  <a href="Docs/release.md">Install the SDK</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="Docs/production.md">Operations</a> ·
  <a href="Docs/TASKFLOW_IMPLEMENTATION_SPEC.vi.md">Tiếng Việt</a>
</p>

Submit a job over HTTP or through the Java SDK. A scheduler releases delayed work, and independent workers adjust how many jobs they accept as load changes. If a worker stops mid-job, another can reclaim the work after its lease expires.

**Delivery is at least once.** TaskFlow rejects stale completion attempts. A handler can still run twice, so use a stable business key for external writes. The [PostgreSQL example](taskflow-tests/src/test/java/io/github/thuantran161/taskflow/InventoryIT.java) shows how to keep inventory correct when a worker disappears after a database commit.

| Explore | What to look for |
| --- | --- |
| [Job lifecycle](Docs/diagrams/job-lifecycle.en.svg) · [CSV sequence](Docs/diagrams/report-sequence.en.svg) | Follow a submission through scheduling, execution, retries and dead letters. |
| [Recovery scenarios](Docs/failure-scenarios/README.md) · [Benchmarks](Docs/benchmarks/README.md) | Inspect worker failures and compare fixed and adaptive concurrency. |
| [Live operations](Docs/production.md#8-live-operations) · [Design decisions](#design-decisions) | Monitor jobs over SSE or STOMP and review the trade-offs behind the queue. |
| [English spec](Docs/TASKFLOW_IMPLEMENTATION_SPEC.md) · [Đặc tả tiếng Việt](Docs/TASKFLOW_IMPLEMENTATION_SPEC.vi.md) | Read the execution contract and release criteria. |

## Before deploying

Read the [production runbook](Docs/production.md) for JWT scopes, Redis Cluster, planned regional handover, per-task timeouts, weighted priority, queue limits and cron. The bundled demo explicitly opts out of authentication and publishes loopback ports. Never use it as a public deployment.

To embed the SDK, run `mvn clean install` and package the [independent consumer](samples/consumer/pom.xml) with `mvn -f samples/consumer/pom.xml clean package`. Run `node scripts/check-release.mjs` to exercise that JAR and the three runtime images against isolated Redis. See the [deployment assessment in Vietnamese](Docs/production-readiness.vi.md). The [JDBC helper](taskflow-core/src/main/java/io/github/thuantran161/taskflow/core/JdbcEffects.java) supports transactional receipts for database effects.

## Run the recovery demo

Install JDK 21, Maven 3.9.x, Node.js 20+ and Docker with Linux containers and Compose v2 or later. Start Docker. The first build downloads dependencies and test images. Node is used for the local command-line scripts, while the runtime is Java.

```sh
mvn clean verify
node scripts/demo.mjs
```

On Windows, `scripts\verify.cmd` can use local distributions in `.tools/jdk-21.0.13.1+2` and `.tools/apache-maven-3.9.11`. This script keeps Maven's cache under `.tools/` and changes the environment only for the build. Use Java 21 on PATH for the host-side Java examples and benchmarks.

The demo creates a unique Compose project with Redis, an API, three workers and a scheduler. It waits for CSV publication, kills a worker before ACK, verifies 1,000 job IDs and files, tests 100 concurrent submissions using one key and exercises retry, DLQ and delayed delivery. It removes its dedicated volumes at exit. [Recorded demo](Docs/failure-scenarios/demo.json).

## Keep a stack running

Build first. The containers mount the compiled classes and dependency directories read-only. Stop the stack before cleaning build outputs.

```sh
docker compose -p taskflow-local -f docker-compose.yml -f compose.demo.yml up -d --wait --scale worker=3
docker compose -p taskflow-local -f docker-compose.yml -f compose.demo.yml port api 8080
```

Use the printed loopback address below. Allow time for the JVMs to initialize. Check `GET /actuator/health` before submitting. This PowerShell example gets the address automatically.

Open `http://<printed-address>/ops/index.html` to follow the queue, recent workers and individual jobs. The demo uses loopback only. In JWT mode, use a token with `ops.read` and add `jobs.read` for job tracking.

```powershell
$address = docker compose -p taskflow-local -f docker-compose.yml -f compose.demo.yml port api 8080
$base = "http://$address/api/v1"
$body = @{
  taskType = 'report.generate'
  payload = @{ name = 'sample'; rows = 500 }
  idempotencyKey = 'sample-report-1'
} | ConvertTo-Json
$job = Invoke-RestMethod -Method Post -Uri "$base/jobs" -ContentType application/json -Body $body
Invoke-RestMethod "$base/jobs/$($job.jobId)"
docker compose -p taskflow-local -f docker-compose.yml -f compose.demo.yml exec -T worker cat "/reports/$($job.jobId).csv"
```

Wait for SUCCEEDED before reading the file. The sample reports the count, sum and mean of integers 1 through rows. File identity uses the original job ID, including across replay. To stop only this stack and preserve its named volumes, run

```sh
docker compose -p taskflow-local -f docker-compose.yml -f compose.demo.yml down
```

## HTTP contract

Outside the demo, send an RS256 bearer token. The API requires jobs.write to submit, jobs.read for status, and ops.read for metrics and queue or worker observations. Invalid authentication returns 401. Insufficient permissions return 403.

| Request | Behavior |
| --- | --- |
| POST /api/v1/jobs | Returns 202 and jobId. Fields are taskType, payload, optional priority (HIGH, NORMAL or LOW), queue, maxAttempts, idempotencyKey and delayMs |
| POST /api/v1/jobs/scheduled | Requires a positive delayMs, up to 365 days |
| GET /api/v1/jobs/{id} | Status, counts, UTC timestamps, trace ID and sanitized failure category |
| GET /api/v1/queues/{queue}/stats | Ready, pending, scheduled, retry and dead counts |
| GET /api/v1/workers | Up to 1,000 recent worker records |
| GET /api/v1/ops/events | SSE snapshots of the configured queue and up to 100 recent workers with ops.read |
| GET /api/v1/jobs/{id}/events | SSE job snapshots until a terminal state with jobs.read |
| GET /ws/ops | STOMP WebSocket upgrade with ops.read on the HTTP handshake |
| GET /actuator/health and /actuator/prometheus | Per-process health and low-cardinality metrics |
| GET /actuator/health/liveness and /actuator/health/readiness | API process health and traffic readiness respectively. Redis outages make readiness return 503 |

Names use ASCII letters, digits, dots, underscores and hyphens, maximum 64 characters, starting with a letter or digit. HTTP bodies are limited to 96 KiB. Normalized JSON payloads are limited to 64 KiB. Attempts default to three including the first and are limited to 100. Identical live keys within one namespace, application, queue and type return the same ID. Changed input returns 409. Invalid input returns 400, missing status 404, oversized body 413, Redis failure 503. Retry ambiguous submissions with the same key.

## Java client and handlers

Use the SDK and core modules on a trusted network. The example assumes TASKFLOW_REDIS_URI points at this project's Redis service.

```java
import io.github.thuantran161.taskflow.core.Jobs.Request;
import io.github.thuantran161.taskflow.sdk.TaskFlowClient;
import java.util.Map;

try (var client = TaskFlowClient.open()) {
    var job = client.submit(new Request("report.generate",
        Map.of("name", "sample", "rows", 500), "default", 3, "sample-report-1", 0L));
    System.out.println(client.status(job.jobId()));
}
```

Register typed handlers before starting a worker. [ReportWorker](taskflow-examples/src/main/java/io/github/thuantran161/taskflow/examples/ReportWorker.java) shows the complete lifecycle, including a shutdown hook. Register the same types on all consumers of one queue. Unknown types and malformed input are permanent failures. Give each additional queue its own workers and scheduler.

## Local tools

For host processes, start just Redis and set TASKFLOW_REDIS_URI to its actual loopback address. Never point the demo at a shared production database.

```powershell
docker compose -p taskflow-dev up -d --wait redis
$address = docker compose -p taskflow-dev port redis 6379
$env:TASKFLOW_REDIS_URI = "redis://$address"
```

Run each long-lived role in its own terminal with the same environment. The CLI inherits Java from PATH. Configure the JWT issuer, audience and public key before starting the API. For isolated local development only, set TASKFLOW_AUTH_MODE=demo.

```sh
node scripts/taskflow.mjs api
node scripts/taskflow.mjs worker
node scripts/taskflow.mjs scheduler
node scripts/taskflow.mjs stats default
node scripts/taskflow.mjs dead default
node scripts/taskflow.mjs status JOB_ID
node scripts/taskflow.mjs history JOB_ID
node scripts/taskflow.mjs pause default
node scripts/taskflow.mjs resume default
node scripts/taskflow.mjs replay JOB_ID REPLAY_KEY
node scripts/taskflow.mjs limit default 100
node scripts/taskflow.mjs region show
```

Pausing stops grants while existing executions may renew. In-flight reads can remain pending until recovery. Replaying a retained dead letter creates a linked job with a new attempt budget. Reuse the same replay key for an uncertain replay request. To stop the Redis-only stack, use `docker compose -p taskflow-dev down`.

## Runtime configuration

Set variables on the corresponding process. The Compose demo supplies its own settings in compose.demo.yml. The Redis-only Compose file uses .env.example for port and memory overrides.

| Variable | Default |
| --- | --- |
| TASKFLOW_AUTH_MODE | jwt |
| TASKFLOW_REDIS_MODE / TASKFLOW_REGION | standalone / unset |
| TASKFLOW_TIMEOUTS / TASKFLOW_CRON_FILE | {} / unset |
| TASKFLOW_REDIS_URI | redis://127.0.0.1:6379 |
| TASKFLOW_REDIS_URI_FILE / TASKFLOW_METRICS_TOKEN_FILE | Optional single-line secret mounts, mutually exclusive with the corresponding direct value |
| TASKFLOW_REDIS_REQUIRE_TLS / TASKFLOW_REDIS_CA_FILE | false / JVM trust roots. A private CA file also requires TLS |
| TASKFLOW_SENTINEL_USER / TASKFLOW_SENTINEL_PASSWORD_FILE | Optional separate Sentinel discovery credentials |
| TASKFLOW_NAMESPACE / TASKFLOW_APPLICATION / TASKFLOW_QUEUE | taskflow / default / default |
| TASKFLOW_CONCURRENCY / TASKFLOW_VIRTUAL | 4 / false |
| TASKFLOW_ADAPTIVE / TASKFLOW_MIN_CONCURRENCY | true / 1 |
| TASKFLOW_LEASE_MS / TASKFLOW_TIMEOUT_MS / TASKFLOW_GRACE_MS | 10000 / 60000 / 10000 |
| TASKFLOW_RETRY_MS / TASKFLOW_MULTIPLIER / TASKFLOW_RETRY_CAP_MS / TASKFLOW_JITTER | 1000 / 2 / 60000 / 0.2 |
| TASKFLOW_DLQ | true |
| TASKFLOW_SUCCESS_TTL_MS / TASKFLOW_DEDUPE_TTL_MS / TASKFLOW_FAILURE_TTL_MS | 86400000 / 86400000 / 604800000 |
| TASKFLOW_METRICS_HOST / TASKFLOW_METRICS_PORT | 127.0.0.1 / 0 (disabled on host worker and scheduler) |
| SERVER_ADDRESS / SERVER_PORT | 127.0.0.1 / 8080 (API) |
| TASKFLOW_REPORT_DIR | target/reports |

## Operational limits

Workers automatically adjust how many jobs they accept at once. They start at `TASKFLOW_CONCURRENCY` and can reduce admission down to `TASKFLOW_MIN_CONCURRENCY`. Set `TASKFLOW_ADAPTIVE=false` to hold capacity fixed. Check **Limit / max** and **Last change** on the operations dashboard. A handler can throw `Jobs.DownstreamOverloaded` to request backoff when its dependency is saturated. Keep unrelated task types on separate worker pools if they need independent limits.

Set `TASKFLOW_MAX_OUTSTANDING` consistently across producers to bound a queue. A full queue returns HTTP 429 with Retry-After or throws `Jobs.QueueFull`. Default 0 disables the count limit. [Configuration, tracing and load tests](Docs/production.md#9-worker-tuning-and-traces).

- Standalone or Redis Cluster with one slot per namespace. Each priority lane uses a separate stream and consumer group. Multi-region operation requires a single writer and controlled infrastructure failover. Use one namespace and consistent retention settings across processes. The scheduler promotes up to 64 jobs and removes up to 100 expired DLQ entries per pass.
- Redis AOF every second can lose recent writes on crash. The admission check reserves approximately 10% of configured Redis memory for existing work. Monitor rejected writes and memory. Lua isolates concurrent operations but cannot roll back arbitrary runtime errors. Reconcile unknown outcomes against the job state.
- A grant counts as an attempt. Its lease protects Redis state only. A handler may run multiple times and must make external effects idempotent. Timeouts request interruption. Handlers that ignore it continue to consume capacity. Set TASKFLOW_TIMEOUTS to override deadlines per type. Pass context.effectKey() to the downstream sink across retries and replays.
- Direct Redis access is trusted. Host metrics require a separate bearer token outside demo mode. Health probes are public. Keep them behind loopback or a secured private network. Avoid sensitive payloads. No application should depend on the optional recovery fixture.
- Test the build with Docker running. Use `mvn test` for the fast module checks and `mvn verify` for the full Testcontainers suite. The standalone Redis configuration check is `scripts/verify-redis.ps1`.

## Architecture

[English diagrams (PDF)](Docs/diagrams/TaskFlow.en.pdf) · [Báo cáo tiếng Việt (PDF)](Docs/diagrams/TaskFlow.vi.pdf) · [Sơ đồ tiếng Việt](Docs/diagrams/README.md)

![HTTP and Java producers share Redis with independent workers and schedulers](Docs/diagrams/architecture.en.svg)

Follow the [job lifecycle](Docs/diagrams/job-lifecycle.en.svg) to see when retries return to the queue. The [CSV example](Docs/diagrams/report-sequence.en.svg) shows why a file can exist before the job reaches `SUCCEEDED`.

## Module boundaries

| Module | Responsibility | Internal dependencies |
| --- | --- | --- |
| taskflow-core | Job contracts, policies and ports | None |
| taskflow-redis | Storage and delivery adapters | core |
| taskflow-sdk | Producer-facing Java API | core, redis |
| taskflow-worker | Dispatch and execution | core, redis |
| taskflow-server | HTTP adapter | core, redis |
| taskflow-scheduler | Delayed delivery | core, redis |
| taskflow-examples | Example producers and worker bootstrap | core, sdk, worker |
| taskflow-tests | Reactor-only verification | All runtime modules in test scope |

The handler recovery fixture is optional. No runtime module depends on the verification harness.

## Design decisions

- [001 · Use Redis Streams for ready work](Docs/decisions/ADR-001-redis-streams.md)
- [002 · Expect redelivery after an interrupted execution](Docs/decisions/ADR-002-at-least-once-delivery.md)
- [003 · Track execution grants separately from delivery](Docs/decisions/ADR-003-job-lifecycle.md)
- [004 · Guard multi-key updates with bounded Lua scripts](Docs/decisions/ADR-004-atomic-state-transitions.md)
- [005 · Fence completion by execution version](Docs/decisions/ADR-005-worker-lease-and-recovery.md)
- [006 · Scope deduplication to a logical submission](Docs/decisions/ADR-006-idempotency.md)
- [007 · Bound completed data without expiring active jobs](Docs/decisions/ADR-007-data-retention.md)
- [008 · Reserve capacity before reading](Docs/decisions/ADR-008-concurrency-model.md)
- [009 · Keep domain contracts independent of runtime adapters](Docs/decisions/ADR-009-module-dependencies.md)
