[Tiếng Việt](TASKFLOW_IMPLEMENTATION_SPEC.vi.md)

# TaskFlow --- Implementation Specification for Coding Agents

> **Project type:** Backend Infrastructure / Distributed Task Processing
> Framework\
> **Primary language:** Java 21\
> **Core infrastructure:** Redis Streams\
> **Build system:** Maven\
> **Deployment:** Docker Compose\
> **Status:** Phases 0–8 and the section 19 extensions are implemented and tested locally. See the [build guide](../README.md).
>
> This document is the source of truth for implementation. Read it
> before changing code. Implement in small, testable phases; do not
> attempt to build the entire system in one pass.

------------------------------------------------------------------------

## 1. Product vision

**TaskFlow — A distributed, fault-tolerant background job processing
framework built with Java 21 and Redis Streams, targeting at-least-once
delivery, atomic job transitions, crash recovery and observable execution.**

For example, an application can submit a report request, immediately
return a job ID and let a separate worker generate the report. The caller
can check progress even if the original HTTP connection has closed.
The framework owns delivery and recovery. The application owns report
generation and safe handling of repeated executions.

[Architecture](diagrams/architecture.en.svg) · [Job lifecycle and recovery](diagrams/job-lifecycle.en.svg) · [CSV example sequence](diagrams/report-sequence.en.svg)

TaskFlow is a reusable, Redis-backed distributed task-processing
framework. It allows an application to submit background jobs and lets
independently running worker processes execute those jobs reliably.

TaskFlow is **infrastructure**, not an e-commerce or CRUD application.
Its purpose is to provide reusable capabilities such as:

-   asynchronous job submission;
-   distributed worker execution;
-   delayed and scheduled jobs;
-   retry with exponential backoff;
-   dead-letter handling;
-   worker crash recovery;
-   idempotency support;
-   queue and worker observability;
-   horizontal scaling.

A small demo application will prove that the framework can be integrated
into a real system. The demo is secondary; the framework is the main
deliverable.

### 1.1 Design goals

1.  **Correctness before raw speed.** Define job lifecycle and failure
    semantics before optimizing.
2.  **At-least-once execution.** A job may be delivered more than once
    after failures. Do not claim exactly-once execution.
3.  **Explicit idempotency.** Provide an idempotency mechanism and
    document that external side effects must also be made idempotent by
    the task handler or downstream service.
4.  **Horizontal scalability.** Multiple worker processes can consume
    from the same Redis Stream consumer group.
5.  **Recoverability.** Jobs left pending by dead workers can be
    reclaimed and retried.
6.  **Observable behavior.** Expose queue depth, job outcomes, retry
    counts, worker health and processing latency.
7.  **Clear separation of concerns.** Core framework code must not
    depend on Spring Boot.
8.  **Reproducible testing.** Integration tests must use a real Redis
    instance, preferably via Testcontainers.

### 1.2 Non-goals for the first release

The following items are outside the initial release.

-   exactly-once execution guarantees;
-   multi-region replication;
-   a custom database or message broker;
-   Kubernetes operators or autoscaling;
-   a web dashboard;
-   arbitrary user-submitted code execution;
-   a general-purpose workflow/DAG engine;
-   distributed transactions across external systems;
-   Kafka integration;
-   RabbitMQ adapters, Redis Cluster, a second job database and custom
    wire protocols;
-   priority queues, cron recurrence, rate limiting and cancellation;
-   a production-grade authentication/authorization system.

Keep extension points possible, but do not build speculative
abstractions.

------------------------------------------------------------------------

### 1.3 Product focus and optional tooling

[JobRunr](https://www.jobrunr.io/en/documentation/) already offers JVM scheduling, retries and monitoring. BullMQ documents [stalled job recovery](https://docs.bullmq.io/guide/jobs/stalled) and [deduplication](https://docs.bullmq.io/guide/jobs/deduplication). Teams seeking a mature scheduler should evaluate existing tools first.

The primary product is a distributed background job framework for Java. The standard workflow is submission through the SDK or HTTP, immediate or scheduled delivery, bounded execution across workers, status queries and operational monitoring. Retries with backoff, DLQ handling, submission deduplication, crash recovery and graceful shutdown are core capabilities. Evaluate this workflow under normal load, saturation and failure.

The JUnit fixture in section 12.5 is an optional tool for teams testing handler redelivery. Add taskflow-tests only in test scope when needed. Core, SDK, API, worker and scheduler must function fully without the fixture. Internal reliability tests remain mandatory. Make no novelty or performance claims without comparative data.

## 2. Technology decisions

Use the following baseline unless a concrete incompatibility is found
and documented.

  --------------------------------------------------------------------------
  Area                    Choice                  Notes
  ----------------------- ----------------------- --------------------------
  Runtime                 Java 21                 Use a supported LTS JDK

  Build                   Maven multi-module      Pin plugin and dependency
                                                  versions

  Core concurrency        Java ExecutorService /  Benchmark before choosing
                          virtual threads where   defaults
                          suitable

  Redis client            Lettuce                 Use its supported
                                                  synchronous/asynchronous
                                                  APIs

  Queue                   Redis Streams +         Primary job delivery
                          Consumer Groups         mechanism

  Delayed jobs            Redis Sorted Set + Lua  Due jobs are promoted into
                          scripts                 a Stream

  Job metadata            Redis Hashes            Store state, attempts,
                                                  timestamps and error
                                                  summary

  API                     Spring Boot 4.2         Management and submission
                                                  API only

  Serialization           Jackson JSON            Version payload schema
                                                  where practical

  Tests                   JUnit 6,                Redis and PostgreSQL
                          Testcontainers          integration tests

  Benchmark               JMH for isolated code;  Do not confuse
                          custom load harness for microbenchmark and system
                          end-to-end              benchmark

  Metrics                 Micrometer + Prometheus Avoid high-cardinality
                          registry                labels

  Local deployment        Docker Compose          Redis, API, workers,
                                                  Prometheus/Grafana
                                                  optionally

  Logging                 SLF4J + Logback         Structured logs preferred
  --------------------------------------------------------------------------

Do not add libraries without explaining why they are needed.

### 2.1 Java version constraints

-   Target Java 21.
-   Virtual threads are available as a finalized feature in Java 21.
-   Do not assume virtual threads automatically improve CPU-bound work.
-   Use bounded concurrency for resource-heavy tasks.
-   Avoid creating an unbounded number of expensive downstream
    operations.
-   Document any preview feature use; preferably avoid preview features.

------------------------------------------------------------------------

## 3. High-level architecture

``` text
              Java producer       External producer
                   |                      |
               Java SDK               REST API
                   +----------+-----------+
                              |
                    JobSubmissionService
                     Core storage ports
                       Redis adapter
                            |
              +-------------v--------------+
              |            Redis           |
              |                            |
              |  Streams: ready jobs       |
              |  Sorted Set: delayed jobs  |
              |  Hashes: job metadata      |
              |  Hash/Set: idempotency     |
              |  Consumer Groups: workers  |
              +-------------+--------------+
                            |
                  Worker processes (N)
                 /          |           \
           Worker A     Worker B     Worker C
              |             |            |
          Handler       Handler       Handler
              \             |            /
                 ACK / retry / fail
                            |
                 Job state + metrics
```

### 3.1 Process model

For the first useful release, support three independently runnable
roles:

1.  **API process** --- accepts job submissions and exposes job status.
2.  **Worker process** --- consumes jobs and executes registered
    handlers.
3.  **Scheduler process** --- promotes due delayed jobs into the ready
    Stream.

For local development, these roles may be launched from one application
with separate commands/profiles, but the architecture must permit
separate processes.

### 3.2 Core components

-   `TaskFlowClient`: producer-facing SDK.
-   `TaskFlowServer`: Spring Boot REST API.
-   `TaskFlowWorker`: worker runtime and handler dispatcher.
-   `TaskFlowScheduler`: delayed-job promotion loop.
-   `JobSubmissionService`: shared validation, submission and scheduling
    for both entry points. Direct SDK use requires trusted Redis access.
-   `JobRepository`: read-only status and history queries.
-   `JobExecutionStore`: atomic execution, retry and completion operations.
-   `DeliverySource`: bounded intake and pending delivery recovery.
-   `RetryPolicy`: retry decision and delay calculation.
-   `RecoveryService`: reclaim stale pending jobs.
-   `MetricsRecorder`: metrics abstraction.
-   `TaskRegistry`: maps task type names to handler implementations.

The core modules must be usable without Spring Boot.

------------------------------------------------------------------------

## 4. Suggested repository structure

Use a Maven multi-module repository. Adjust names only if the repository
already has an established structure.

``` text
taskflow/
├── pom.xml
├── README.md
├── scripts/
├── LICENSE
├── .gitignore
├── docker-compose.yml
├── .env.example
├── Docs/
│   ├── TASKFLOW_IMPLEMENTATION_SPEC.md
│   ├── TASKFLOW_IMPLEMENTATION_SPEC.vi.md
│   ├── architecture.md
│   ├── job-lifecycle.md
│   ├── delivery-semantics.md
│   ├── failure-recovery.md
│   ├── benchmark-plan.md
│   └── decisions/
├── taskflow-core/
│   └── src/main/java/.../{model,handler,policy,exception,port,service}/
├── taskflow-redis/
│   └── src/main/java/...
├── taskflow-sdk/
│   └── src/main/java/...
├── taskflow-worker/
│   └── src/main/java/...
├── taskflow-server/
│   └── src/main/java/...
├── taskflow-scheduler/
│   └── src/main/java/...
├── taskflow-examples/
│   └── src/main/java/...
└── taskflow-tests/
    └── src/test/java/...
```

Suggested dependency direction:

``` text
consumer -> dependency
redis -> core
sdk, server, worker, scheduler -> core, redis
examples -> sdk, core (worker only for the demo bootstrap)
tests -> modules under test
```

Keep dependency direction acyclic. If the exact graph needs adjustment,
explain it in an architecture decision record.

Keep shared types in core until a separate module has a clear owner.
Core defines use cases and ports without Spring, Lettuce or Redis command
types. Runtime entry points wire the adapters. Keep Redis repositories,
queue access, script loading and configuration in taskflow-redis.
Define operations at the boundary of a complete state change, for example

```java
public interface JobExecutionStore {
    ExecutionLease startExecution(JobDelivery delivery);
    void complete(ExecutionLease lease);
    void scheduleRetry(ExecutionLease lease, Instant retryAt, FailureInfo failure);
    void deadLetter(ExecutionLease lease, FailureInfo failure);
}
```

Expose stale ownership and ambiguous write outcomes explicitly to callers.
Never give handlers a raw ACK operation.

------------------------------------------------------------------------

## 5. Public developer experience

TaskFlow should be simple for an application developer to use.

### 5.1 Registering a task

Use a typed handler interface in the initial implementation.
Annotation-based registration may be added later, but do not make
reflection a requirement for the MVP.

Illustrative API:

``` java
public interface TaskHandler<T> {
    TaskResult execute(T payload, TaskContext context) throws Exception;
}
```

Example handler:

``` java
public record EmailPayload(String recipient, String subject, String body) {}

public final class SendEmailHandler implements TaskHandler<EmailPayload> {
    @Override
    public TaskResult execute(EmailPayload payload, TaskContext context) {
        // Demo implementation only. A real email provider is outside the core.
        return TaskResult.success();
    }
}
```

Register the handler with a stable task type name:

``` java
TaskRegistry registry = TaskRegistry.builder()
    .register("email.send", EmailPayload.class, new SendEmailHandler())
    .build();
```

### 5.2 Submitting a task

Illustrative API:

``` java
TaskSubmission submission = taskFlowClient.submit(
    TaskSubmissionRequest.builder()
        .taskType("email.send")
        .payload(new EmailPayload(
            "user@example.com",
            "Welcome",
            "Thanks for registering."
        ))
        .queue("default")
        .maxAttempts(3)
        .idempotencyKey("welcome-email:user-123")
        .build()
);

String jobId = submission.jobId();
```

Delayed submission:

``` java
taskFlowClient.schedule(request, Duration.ofMinutes(10));
```

The public API shown here is a design target, not an instruction to
implement every overload immediately. Keep the first API small and
coherent.

### 5.3 Job status

``` java
JobStatus status = taskFlowClient.getJobStatus(jobId);
```

Expose at least:

-   job ID;
-   task type;
-   queue;
-   status;
-   attempt count;
-   maximum attempts;
-   created time;
-   scheduled time, if any;
-   started time;
-   completed time;
-   last error summary.

Do not expose secrets or full sensitive payloads in status responses.

------------------------------------------------------------------------

## 6. Job model and lifecycle

### 6.1 Job fields

A job should contain:

  Field              Description
  ------------------ ------------------------------------------
  `jobId`            Unique identifier
  `taskType`         Stable handler identifier
  `payload`          JSON payload
  `queue`            Logical queue name
  `workerId`         Current execution owner, if any
  `executionVersion` Monotonically increasing fencing token per job
  `leaseExpiresAt`   Redis-time deadline for the current owner
  `streamEntryId`    Current ready delivery, if any
  `recoveryCount`    Number of abandoned executions replaced
  `queuedAt`         Time of the latest promotion or immediate enqueue
  `originalJobId`    Source job for an administrative replay
  `status`           Current lifecycle state
  `attempt`          Current execution attempt
  `maxAttempts`      Maximum allowed attempts
  `createdAt`        Creation timestamp
  `scheduledAt`      Due time for delayed jobs
  `startedAt`        Latest execution start
  `completedAt`      Terminal completion time
  `idempotencyKey`   Optional producer-side deduplication key
  `lastError`        Sanitized error summary
  `traceId`          Optional correlation identifier

Store timestamps in UTC. Prefer epoch milliseconds in Redis and ISO-8601
UTC in API responses.

### 6.2 States

Use these states in the first version.

``` text
SCHEDULED
    |
    v
QUEUED
    |
    v
RUNNING
  /   \
 v     v
SUCCEEDED  RETRY_WAIT
              |
              v
           QUEUED

RUNNING -> RUNNING (expired lease, replacement execution)
RUNNING -> FAILED (permanent failure or exhausted budget, DLQ disabled)
RUNNING -> DEAD_LETTER (same conditions, DLQ enabled by default)
```

Additional terminal state `CANCELLED` may be added after the core
lifecycle is stable.

Important: Redis Stream delivery state and TaskFlow business job state
are related but not identical. A message can be pending in a consumer
group's Pending Entries List while the job hash says `RUNNING`. Document
reconciliation behavior.

### 6.3 State transition rules

-   A newly accepted immediate job becomes `QUEUED`.
-   A delayed job becomes `SCHEDULED`.
-   A worker claims a job and changes it to `RUNNING`.
-   Commit success and ACK in one guarded operation.
-   A retryable failure changes it to `RETRY_WAIT`, schedules a future
    retry, and ACKs the current Stream entry only after the retry has
    been durably recorded.
-   A non-retryable failure or exhausted attempt budget changes it to
    `FAILED` or `DEAD_LETTER` according to configured policy.
-   Guard every transition by expected state and delivery identity.

Do not ACK a message before its next state/retry record is safely
written. Use Lua scripts or another atomic Redis operation for multi-key
state transitions when required. Account for Redis Cluster key-slot
constraints if cluster support is ever added; cluster support is not
part of the MVP.

### 6.4 Transition and attempt contract

| From | To | Required condition |
|---|---|---|
| New | QUEUED or SCHEDULED | Atomic accepted submission |
| SCHEDULED or RETRY_WAIT | QUEUED | Due according to Redis time |
| QUEUED | RUNNING | Current pending delivery and available attempt |
| RUNNING | RUNNING | Expired owner replaced with fresh version and attempt |
| RUNNING | SUCCEEDED | Current owner reports success |
| RUNNING | RETRY_WAIT | Retryable failure with remaining budget |
| RUNNING | DEAD_LETTER or FAILED | Permanent failure or exhausted attempts, including expired final execution |
| QUEUED | DEAD_LETTER or FAILED | Invalid payload or unsupported type detected before start |

All other transitions are forbidden. Terminal states are immutable.
An unreadable envelope without a usable job ID goes to a quarantine
DLQ with source entry ID and sanitized reason before ACK.

Start at attempt zero. Increment once when Redis grants an execution,
including a replacement after expiry. A crash after the grant consumes
that attempt even if the handler never starts. A crash before the grant
does not. maxAttempts includes the first grant. Never derive attempts
from Stream delivery counts. On expiry of the last grant, recovery
finalizes the failure without invoking the handler again. A lost Redis
response is an unknown result. Reconcile state before retrying a write,
without charging another attempt or classifying it as a handler failure.
Delivery is at least once subject to persistence, availability and the
attempt budget. Successful handler completion is never guaranteed.

------------------------------------------------------------------------

## 7. Redis data model

Use a configurable namespace prefix, defaulting to `taskflow`.

Example key layout:

``` text
taskflow:jobs:<jobId>                 HASH
taskflow:stream:<queue>               STREAM
taskflow:delayed:<queue>              ZSET
taskflow:dedupe:<hashOfKey>           STRING or HASH
taskflow:dead:<queue>                 STREAM
taskflow:workers:<workerId>           HASH
taskflow:history:<jobId>              bounded execution history
taskflow:metrics:<timeBucket>         HASH (optional; prefer Prometheus for metrics)
```

### 7.1 Redis Streams

-   One Stream per logical queue is acceptable for the MVP.
-   Use one stable group per queue. Create it at 0-0 with MKSTREAM so
    jobs submitted before the first worker are eligible.
-   Each worker instance uses a unique consumer name.
-   Use `XREADGROUP` to consume.
-   Use `XACK` only after the job outcome has been durably recorded.
-   Use `XPENDING` for diagnostics.
-   Use `XAUTOCLAIM` with a conservative idle threshold and a bounded
    scan cursor. Apply section 8.3 before authorizing execution.

### 7.2 Delayed jobs

Use a Sorted Set:

-   member: job ID;
-   score: scheduled time in epoch milliseconds.

The scheduler periodically fetches due members and atomically performs the following steps.

1.
verifies the job is still eligible
2. adds the job to the ready Stream;
3. updates its state to `QUEUED`
4. removes it from the delayed Sorted
Set.

Use a Lua script to avoid duplicate promotion when multiple scheduler
instances run. For the MVP, one scheduler instance is sufficient, but
the promotion operation should be safe if two instances race.

### 7.3 Idempotency

Producer idempotency prevents duplicate submissions when a client
retries an API request. It does **not** guarantee that task side effects
happen once.

-   Accept an optional idempotency key.
-   Scope the key by namespace, application, queue and task type.
-   Store a mapping to the existing job ID with a configurable TTL.
-   Make the deduplication check and job creation atomic.
-   Return the existing job ID for an identical request. Reject different
    content under the same live key with a conflict (HTTP 409). Compare
    canonical request fields before deriving server timestamps.
-   Document that handler side effects need their own idempotency
    strategy.

### 7.4 Redis persistence

Document that job durability depends on Redis persistence and deployment
configuration. For local development, enable AOF in Docker Compose. Do
not claim that Redis Streams alone make data durable under every failure
mode.

### 7.5 Atomic operations

Keep versioned Lua resources in taskflow-redis/src/main/resources/lua/.
Use the operation names below as script basenames. Validate arguments,
key types, state, ownership and expected entry IDs before mutation.
Script isolation does not roll back writes on runtime errors. Bound work
per call, surface partial failures and test reconciliation after faults.

| Operation | Changes committed together |
|---|---|
| enqueue | Check dedupe, create metadata, XADD, save entry ID and mapping |
| schedule | Check dedupe, create metadata, ZADD, save mapping |
| start-execution | Verify pending owner, grant lease, increment version and attempt, set RUNNING |
| complete-job | Verify lease, record SUCCEEDED, apply retention, XACK |
| retry-job | Verify lease, record RETRY_WAIT, ZADD due time, XACK |
| dead-letter-job | Validate failure authority, append DLQ if enabled, finalize, XACK |
| promote-job | Verify state and current due score, XADD, save new entry ID and QUEUED, ZREM |
| renew-lease | Verify live grant, extend within execution deadline |
| recover-job | Check pending ownership and expiry, replace grant or finalize exhaustion |

Clear active ownership on exit from RUNNING. Record history with the
corresponding transition when enabled. Keep the last finalized entry ID
and version for reconciliation. A repeated completion after a lost reply
must never append another DLQ record, schedule another retry or ACK a
newer entry. Treat Redis persistence guarantees separately from atomicity.

### 7.6 Retention and capacity

Start with configurable defaults and tune them from measured memory use.

| Data | Default |
|---|---|
| SUCCEEDED metadata | 24 hours from completion |
| FAILED and DEAD_LETTER metadata | 7 days from completion |
| DLQ entry and replay payload | 7 days, independent of source cleanup |
| Idempotency mapping | Keep while active, then 24 hours from completion |
| Worker record | 60 seconds from last heartbeat |
| Execution history | Last 20 grants, expires with job metadata |
| QUEUED, RUNNING, SCHEDULED and RETRY_WAIT | No automatic expiry |

Ensure metadata outlives every live mapping. Keep a secure payload
reference valid through the DLQ replay window or store a protected copy.
With the single-group design, XDEL only after confirmed XACK in the
outcome script. Never trim by length or age across unread or pending
work. Delete expired DLQ entries in bounded batches. Revisit deletion
before adding another consumer group.

Use dedicated Redis with an explicit memory budget and noeviction.
Monitor memory, rejected writes, oldest jobs and cleanup lag. Throttle
admission before capacity runs out. Return a retryable unavailable
response on rejected writes, preserve pending deliveries and reconcile
uncertain submissions by key. Alert on orphaned active records.

------------------------------------------------------------------------

## 8. Worker execution and concurrency

### 8.1 Worker responsibilities

A worker must:

1.  connect to Redis;
2.  ensure the consumer group exists (handle the already-exists
    response);
3.  read a message;
4.  validate and deserialize the payload;
5.  resolve the task handler;
6.  execute it under configured concurrency limits;
7.  record success or failure;
8.  ACK only after durable outcome recording;
9.  emit logs and metrics.

### 8.2 Concurrency model

Provide a configurable worker concurrency setting.

Initial recommended implementation:

-   Use a bounded `ExecutorService` for CPU-bound or general blocking
    handlers.
-   Benchmark a virtual-thread execution mode for I/O-heavy handlers, with
    explicit concurrency limits around scarce resources.
-   Keep Redis polling separate from task execution so slow handlers do
    not block message intake and recovery.
-   Do not use an unbounded queue or unbounded task submission.
-   Reserve capacity before polling or reclaiming. Limit read count to
    free slots, release unused permits and pause reads when saturated.
    Use a separate connection for blocking reads so renewals can proceed.
-   Ensure shutdown is graceful: stop fetching new jobs, allow a
    configured grace period, then interrupt remaining work if necessary.

Do not assume a single `ThreadPoolExecutor` design is optimal for every
handler. Make the execution strategy explicit and testable.

### 8.3 Long-running tasks

A long-running handler must not be reclaimed by another worker while it
is still legitimately executing.

Worker heartbeat reports process health. A job lease grants execution
authority. Stream pending idle time selects recovery candidates. Writing
a heartbeat hash does not reset pending idle time.

1. Use unique worker IDs per process incarnation and Redis time for
   deadlines. Every new grant increments executionVersion. Capture
   jobId, workerId, executionVersion and streamEntryId in an immutable lease.
2. Require RUNNING, matching identifiers and an unexpired lease on every
   renewal, completion, retry or handler failure. Reject stale requests
   without writing or ACKing. Expired owners cannot renew.
3. Renew periodically on a dedicated executor. In the same guarded
   script refresh pending idle time with XCLAIM JUSTID for the current
   entry and owner. Verify the entry is still pending. Stop on lost
   authority and request cooperative cancellation.
4. XAUTOCLAIM transfers pending ownership only. Verify the claimant
   still owns the pending entry inside the recovery script. If the job
   lease is live, restore pending ownership to the lease holder without
   starting work. For an expired grant increment recoveryCount on
   replacement and apply section 6.4. For QUEUED work abandoned before
   start, grant its first execution normally. Revisit interrupted claims
   on subsequent scans. Reconcile missing or mismatched metadata explicitly.
5. An old handler can resume after a pause. Its token fences Redis writes
   only. Use stable business idempotency keys or downstream fencing for
   external effects. Do not use the changing attempt number as a dedupe key.

Configure a finite execution timeout per task type. Cap lease renewal at
the execution deadline. On timeout request interruption, stop renewal
and let recovery apply the attempt budget. Java interruption is cooperative.
Keep the local permit until the handler exits and alert on stuck work.
Validate positive limits, heartbeat below worker TTL, renewal interval
well below lease duration and reclaim idle threshold at least the lease
duration. Reject invalid configuration at startup.

### 8.4 Graceful shutdown

-   Stop accepting new messages.
-   Finish in-flight tasks within a configured timeout.
-   Persist final state before ACK.
-   If shutdown exceeds the grace period, leave unfinished messages
    pending for later recovery.
-   Do not ACK jobs that did not finish.
-   Continue renewing during drain, then stop renewal and reject late
    completions after the grace period.

------------------------------------------------------------------------

## 9. Retry, backoff and dead-letter behavior

### 9.1 Retry policy

Implement configurable:

-   maximum attempts;
-   initial delay;
-   multiplier;
-   maximum delay;
-   optional jitter;
-   retryable exception classification.

Example exponential backoff:

``` text
delay = min(initialDelay * multiplier^(attempt - 1), maxDelay)
```

Add jitter to reduce synchronized retry storms. Keep the calculation
deterministic in unit tests by injecting a random source or disabling
jitter in tests.

### 9.2 Failure classes

Distinguish:

-   retryable application exception;
-   non-retryable application exception;
-   malformed payload / deserialization error;
-   unknown task type;
-   infrastructure failure (Redis unavailable);
-   worker shutdown/interruption.

Do not retry malformed messages forever. Route poison messages to a
dead-letter path with an error reason.

### 9.3 Dead Letter Queue

A DLQ entry should preserve:

-   original job ID;
-   task type;
-   original payload or a secure reference to it;
-   final error summary;
-   attempt count;
-   failed timestamp;
-   source queue;
-   correlation/trace ID.

Provide an administrative API or CLI command to inspect DLQ entries.
For V1, replay creates a new job with originalJobId, a fresh attempt
budget and an independent replay request key. Preserve the terminal
source and protect repeated replay requests against duplicate creation.

------------------------------------------------------------------------

## 10. API surface

Spring Boot is an adapter around the framework, not the framework
itself.

Initial endpoints:

  Method   Endpoint                         Purpose
  -------- -------------------------------- -------------------------
  `POST`   `/api/v1/jobs`                   Submit immediate job
  `POST`   `/api/v1/jobs/scheduled`         Submit delayed job
  `GET`    `/api/v1/jobs/{jobId}`           Read job status
  `GET`    `/api/v1/queues/{queue}/stats`   Queue statistics
  `GET`    `/api/v1/workers`                Worker heartbeat/status
  `GET`    `/actuator/health`               Health check
  `GET`    `/actuator/prometheus`           Metrics scrape endpoint

Return appropriate HTTP status codes and structured error bodies.
Validate queue names, task types, payload size and retry limits. Set a
reasonable maximum payload size. Do not expose Redis credentials.

The worker must be able to run without the REST API process. A producer
may use the SDK directly where appropriate.

------------------------------------------------------------------------

## 11. Observability

Expose bounded execution history through a restricted job detail view
in V1. Record attempt, execution version, worker ID, timestamps, duration,
outcome (including LEASE_EXPIRED) and sanitized error. Separate ready
backlog, pending, scheduled, retry and DLQ counts. Stream length alone
is not ready queue depth. Measure queue wait from the latest queuedAt.

Expose low-cardinality metrics such as:

-   `taskflow_jobs_submitted_total`
-   `taskflow_jobs_started_total`
-   `taskflow_jobs_succeeded_total`
-   `taskflow_jobs_failed_total`
-   `taskflow_jobs_retried_total`
-   `taskflow_jobs_dead_lettered_total`
-   `taskflow_job_execution_duration_seconds`
-   `taskflow_queue_wait_duration_seconds`
-   `taskflow_queue_depth`
-   `taskflow_worker_active`
-   `taskflow_worker_heartbeat_age_seconds`
-   `taskflow_recoveries_total`
-   `taskflow_stale_completions_rejected_total`
-   `taskflow_execution_timeouts_total`

Do not put `jobId`, user ID, arbitrary task payload or other unbounded
values into Prometheus labels.

Use structured logs with fields such as `jobId`, `taskType`, `queue`,
`workerId`, `attempt` and `traceId`. Never log secrets or sensitive
payload contents by default.

------------------------------------------------------------------------

## 12. Testing strategy

Testing is a first-class feature. A successful build is not sufficient.

### 12.1 Unit tests

Cover:

-   retry delay calculation;
-   jitter bounds;
-   state transition validation;
-   task registration and handler lookup;
-   payload serialization/deserialization;
-   idempotency key hashing/scoping;
-   queue name and request validation;
-   error classification;
-   scheduler due-time calculation.

### 12.2 Redis integration tests

Use Testcontainers with a real Redis image. Cover:

-   enqueue and consume;
-   consumer group creation;
-   ACK behavior;
-   pending entry visibility;
-   stale message reclaim with `XAUTOCLAIM`;
-   delayed job promotion;
-   concurrent scheduler race;
-   atomic idempotent submission;
-   retry scheduling;
-   DLQ routing;
-   Redis reconnect behavior.

### 12.3 Failure-injection tests

At minimum:

1.  Kill a worker after it receives a job but before it ACKs.
2.  Kill a worker after the handler side effect but before ACK.
3.  Restart Redis during load (document expected behavior based on
    persistence configuration).
4.  Make a handler fail repeatedly.
5.  Submit the same idempotency key concurrently.
6.  Run two scheduler instances against the same delayed queue.
7.  Make a handler run longer than the normal reclaim idle threshold and
    verify it is not incorrectly reclaimed.
8.  Pause A until B takes over, resume A and reject A's renewal, success,
    retry, DLQ and ACK attempts. Verify B's pending delivery survives.
9.  Force pending ownership transfer while a lease is valid. Restore the
    owner and prove that only one grant exists.
10. Lose the Redis reply after a committed transition and retry the
    operation. Assert one logical outcome and no duplicate scheduling.
11. Crash before and after a grant, exhaust the final grant and verify
    attempt accounting. Test a handler that ignores interruption.
12. Exercise memory pressure, wrong key types, expiry, cleanup, long
    schedules, mismatched dedupe requests and unread entries before group
    creation. Verify no acknowledged acceptance of rejected submissions.
13. Saturate the executor and verify bounded intake and timely renewals.

For the "side effect succeeded but ACK did not happen" case, demonstrate
at-least-once behavior and idempotent handler design. Do not claim the
framework can automatically prevent duplicate external side effects.

### 12.4 Test quality

-   Tests must be deterministic.
-   Avoid arbitrary sleeps when a polling condition or test hook can be
    used.
-   Use short timeouts only in test configuration.
-   Do not disable tests to make the build pass.
-   Keep integration tests separate from fast unit tests.

------------------------------------------------------------------------

### 12.5 Optional handler recovery test fixture

Use JUnit, a real Redis container, two workers and a local report sink. Build test-only hooks in Phase 5 and publish the fixture and example in Phase 7. Accept a handler factory, synthetic input, a stable business key and a probe that counts committed external results. Isolate each run. Never enable failure injection on production endpoints.

1. Pause A after the sink commits and before completion. Stop renewal, wait for expiry and let B acquire the next grant. Resume A while B owns the pending entry, reject A's completion, then let B finish.
2. Use an append-only sink as a negative control. The checker must detect two results. Repeat with a sink that atomically enforces the business key. Expect two handler calls, one external result, one rejected stale completion, one terminal success and zero pending entries.
3. Export sanitized JSON and a Markdown timeline with seed, configuration, Redis/JDK versions, grants, owner changes, effect counts, ACK outcome, recovery duration and violated assertions. Fail CI on unexpected counts, missing observations or timeout. Verify the negative control separately. Provide one documented Maven command from a clean checkout.

The probe measures the configured sink only. Repeat runs with identical inputs and checkpoints without assuming identical timing or exactly-once effects for other systems.

## 13. Benchmark plan

Benchmark the system only after correctness and recovery behavior are
tested.

### 13.1 Workloads

Create at least three workloads:

1.  **No-op task:** measures queue and framework overhead.
2.  **I/O-like task:** simulated or local controlled wait; measures
    concurrency behavior.
3.  **CPU-bound task:** deterministic computation; measures CPU scaling.

### 13.2 Variables

Vary:

-   worker process count: 1, 2, 4, 8;
-   worker concurrency per process;
-   batch/read size;
-   payload size;
-   task duration;
-   retry rate;
-   producer submission rate.

### 13.3 Metrics

Report:

-   jobs per second;
-   p50, p95 and p99 end-to-end latency;
-   queue wait time;
-   execution time;
-   CPU and memory usage;
-   Redis CPU/memory;
-   failed/retried jobs;
-   recovery time after worker termination.

Use repeatable runs and state the machine specifications, JDK version,
Redis version, Docker settings and workload. Never invent benchmark
numbers or present theoretical calculations as measured results.

### 13.4 Performance correctness

-   Compare one worker process against multiple processes.
-   Compare bounded platform threads and virtual threads for I/O-bound
    tasks.
-   Do not compare different workloads as if they were equivalent.
-   Identify bottlenecks before optimizing.
-   Keep raw benchmark output and scripts in the repository.

------------------------------------------------------------------------

## 14. Security and operational safeguards

-   Bind management endpoints to an appropriate interface; do not expose
    them publicly by default.
-   Use environment variables for Redis credentials and secrets.
-   Include `.env.example`, never commit real `.env` files.
-   Validate payload size and task type.
-   Do not execute arbitrary code from job payloads.
-   Avoid logging full payloads.
-   Configure connection/read timeouts.
-   Handle Redis reconnects with bounded backoff.
-   Ensure shutdown hooks close clients and executors.
-   Document that Redis is a trusted infrastructure dependency and
    should not be publicly exposed.

------------------------------------------------------------------------

## 15. Implementation phases and acceptance criteria

Build sequentially. Run relevant unit, integration and failure tests in
each phase, update documentation and fix failures before advancing.
The phase numbers below are delivery milestones. P0 covers atomicity,
leases, fencing, retention, timeouts and backpressure. P1 includes
configuration validation in the MVP and operational tools in V1.

### Phase 0 --- Architecture and skeleton

Inspect the workspace and toolchain, confirm module boundaries, pin Java
21 and Maven dependencies and add lightweight quality checks. Provide a
README, example environment and minimal Redis Compose service with AOF,
persistent volume and a health check. Pin the Redis image for tests too.

Create short ADRs under Docs/decisions/ covering context, alternatives,
decision, rationale and trade-offs.

1. ADR-001-redis-streams.md
2. ADR-002-at-least-once-delivery.md
3. ADR-003-job-lifecycle.md
4. ADR-004-atomic-state-transitions.md
5. ADR-005-worker-lease-and-recovery.md
6. ADR-006-idempotency.md
7. ADR-007-data-retention.md
8. ADR-008-concurrency-model.md
9. ADR-009-module-dependencies.md

Acceptance requires a successful mvn clean verify, a verified Redis
startup, an acyclic dependency graph and a Spring-free core.

### Phase 1 --- Immediate jobs

Implement typed handlers, registry, job model, configuration validation,
Redis wiring, basic state persistence and minimal submit/status API.
Use a single in-flight slot and persist outcomes before ACK from day one.

Acceptance requires a separate worker to execute a submitted job through
QUEUED, RUNNING and SUCCEEDED with real Redis. Reject duplicate handler
registration and invalid settings. Test submission before worker startup.

### Phase 2 --- Atomic operations and idempotency

Implement shared SDK/API submission, guarded start and completion,
versioned grants, attempt accounting and write reconciliation. Add the
remaining scripts alongside the features that use them.

Acceptance requires 100 concurrent identical keyed submissions to return
one ID and create one logical job. Test conflicting payloads, lost replies,
stale versions and the pending list after completion.

### Phase 3 --- Scheduler, retry and DLQ

Implement atomic scheduled submission, due promotion, backoff with
bounded jitter, exception classification, poison handling and DLQ inspection.

Acceptance requires two schedulers to promote a due job exactly once per
cycle and never early. Verify retry ordering, terminal policy, exhausted
attempts and malformed messages with both metadata and pending assertions.

### Phase 4 --- Concurrency, timeout and backpressure

Implement bounded dispatch, separate polling, capacity reservation,
per-task deadlines, cooperative cancellation and graceful draining.
Keep virtual threads opt-in pending comparative measurements.

Acceptance requires bounded intake during overload, no premature permit
release, no ACK for unfinished work and a documented saturation policy.

### Phase 5 --- Leases, recovery and shutdown

Implement worker identity, process heartbeat, periodic renewal, pending
recovery, expired-grant replacement and shutdown coordination.

Acceptance requires crash recovery before and after handler side effects,
safe handling of long jobs, rejection of stale completions and bounded
attempts after repeated crashes. Demonstrate handler idempotency.

### Phase 6 --- Observability and retention

Implement section 7.6, structured logs, correlation IDs, worker and queue
statistics, health checks, Prometheus and CLI commands for starting
worker/scheduler and inspecting jobs and DLQ entries.

Acceptance requires working scrapes from separate roles, bounded labels,
sanitized operational output and cleanup tests under pressure. Verify
that pending work and live replay references survive cleanup.

### Phase 7 --- Reliability and benchmarks

Evaluate the optional section 12.5 fixture separately with both duplicate detection and idempotent cases. Run the full failure matrix and Redis interruption tests. Profile CPU,
heap and threads. Run section 13 with controlled workloads and compare
fixed platform threads and bounded virtual threads.

Acceptance requires reproducible scripts, raw results, environment,
limitations and bottleneck analysis. Report throughput, p50/p95/p99,
CPU and RAM for 1, 2, 4 and 8 workers. Never estimate missing results.

### Phase 8 --- SDK, documentation and demo

Polish the SDK, complete Compose for all roles, add a report generation
example and document quick start, failure scenarios and sequence diagrams
for success, retry and crash recovery. Keep raw results under Docs/benchmarks/
and runnable scenarios documented under Docs/failure-scenarios/.

Acceptance requires a clean-checkout walkthrough with these demonstrations.

- Submit 1,000 jobs to three workers, kill one during execution, reclaim
  abandoned work and reconcile every job ID. Report duplicate executions.
- Disable jitter, fail four attempts with 1, 2 and 4 second waits and
  inspect the DLQ record.
- Repeat the 100-request dedupe test through the public API.
- Present worker scaling and platform versus virtual thread measurements
  for matching CPU and I/O workloads.

### Release boundaries

Phases 0 through 6 deliver the functional MVP. Phases 7 and 8 provide
the evidence and developer experience required by section 16.
For the full V1 milestone add bounded history, administrative DLQ replay
and queue pause/resume. Pause stops new grants while active leases keep
renewing and accepted jobs stay queued. Test replay dedupe and resume.

Defer rate limiting, cancellation and priority queues to V1.1. Evaluate
separate high, normal and low streams with weighted service (for example
6:3:1) and starvation tests before exposing priority in the SDK. Consider
cron scheduling and OpenTelemetry in V1.2. A dashboard remains optional
afterward. These extensions are outside the portfolio release criteria.

------------------------------------------------------------------------

## 16. Definition of done

The first portfolio-ready release is done only when:

-   [x] Java 21 Maven project builds cleanly.
-   [x] Core does not depend on Spring Boot.
-   [x] Producer can submit immediate jobs.
-   [x] Worker processes can execute registered handlers.
-   [x] Job state can be queried.
-   [x] Redis Streams consumer groups are used correctly.
-   [x] Retry with backoff works.
-   [x] Dead-letter handling works.
-   [x] Delayed scheduling works.
-   [x] Stale pending jobs can be reclaimed.
-   [x] Producer idempotency works atomically.
-   [x] Worker shutdown is graceful.
-   [x] Integration and failure-injection tests pass.
-   [x] Metrics and structured logs are available.
-   [x] Docker Compose demo works from a clean checkout.
-   [x] Benchmark results are reproducible and honestly reported.
-   [x] Architecture, delivery semantics and limitations are documented.
-   [x] Expired workers cannot mutate outcomes or ACK newer work.
-   [x] Timeout, saturation, retention and memory pressure tests pass.
-   [x] Direct SDK and HTTP submissions share validation and dedupe rules.
-   [x] Submission, execution, recovery and status queries work without the section 12.5 fixture.
-   [x] All nine ADRs and five demonstrations are documented.

------------------------------------------------------------------------

### Implementation notes

See the [runbook](../README.md), [phase record](implementation.md), [failure scenarios](failure-scenarios/README.md) and [measurements](benchmarks/README.md). Early API sketches describe the design target. The implementation uses Jobs.Request, TaskRegistry.register and TaskFlowClient. Handlers return normally on success and throw on failure. SDK and API share the RedisStore submission path. One Lua resource shares guards across operations. Use TASKFLOW_TIMEOUTS for per-task deadlines. The optional recovery fixture is test-only. Section 19 adds cluster routing, scoped JWT access and controlled handover. Verification is local.

## 17. Engineering rules for the coding agent

Follow these rules throughout implementation:

1.  **Inspect before editing.** Do not overwrite an existing project
    blindly.
2.  **Plan first.** Summarize the current repository, propose the next
    small change and identify risks.
3.  **Implement incrementally.** Complete one phase or vertical slice at
    a time.
4.  **Compile and test after each meaningful change.**
5.  **Do not fake functionality.** No placeholder methods that report
    success without doing the work.
6.  **Do not silently swallow exceptions.** Classify, log safely and
    surface failures.
7.  **Do not claim exactly-once delivery.** The system provides
    at-least-once execution with idempotency support.
8.  **Do not ACK early.** Persist the outcome or retry record before
    ACK.
9.  **Do not use an unbounded worker queue.**
10. **Do not add Kafka, Kubernetes, a dashboard or unrelated
    technologies unless explicitly requested.**
11. **Do not optimize without measurements.**
12. **Do not invent benchmark results.**
13. **Keep public APIs small and typed.**
14. **Write tests for concurrency and failure paths, not only happy
    paths.**
15. **Document important design decisions** in `Docs/decisions/` using
    short ADRs.
16. **Update this specification** when an intentional design change is
    made; explain why.
17. **Never commit secrets, credentials, local environment files or real
    user data.**

### Required response after each implementation phase

At the end of each phase, report:

-   what was implemented;
-   key files/modules changed;
-   commands executed;
-   test/build results;
-   known limitations or risks;
-   the next proposed phase.

Do not claim a test passed unless it was actually run and its result
observed.

------------------------------------------------------------------------

## 18. Original bootstrap instructions (completed)

Start with **Phase 0 only**.

1.  Inspect the current repository and available Java/Maven environment.
2.  Report the existing structure and any constraints.
3.  Propose the Maven module layout and dependency graph.
4.  Create the Phase 0 skeleton, build configuration, ADRs and Redis Compose baseline.
5.  Verify Redis startup and run `mvn clean verify`.
6.  Report exact results and stop. Do not implement the queue engine
    until the skeleton is verified.

The long-term goal is a reliable, measurable and reusable distributed
task-processing framework---not merely a demo that appears to work.

## 19. Production extension for reuse

This section supersedes the corresponding initial exclusions in sections 1.2 and 15. Preserve standalone Redis and legacy jobs. Delivery remains at least once, with no exactly-once guarantee for external effects.

| Capability | Acceptance |
|---|---|
| Access control | JWT by default. Check signature, issuer, audience, expiry and scopes. Explicit opt-in demo mode. Verify 401, 403 and successful calls. |
| Redis Cluster | Lettuce routing, one hash slot per namespace and declared Lua keys. Test dedupe, retry, ACK and history against three primaries. |
| Multiple regions | One writer region at a time. Conditional handover with increasing generations. Reject late completions and exercise failback. Never promote based on connectivity loss alone. |
| Deadlines and effects | Apply per-type timeouts at grant. Preserve the business effect key through retries and replays. Verify atomic publication at the sink. |
| Priority | HIGH, NORMAL and LOW with 6:3:1 service under saturation and FIFO within each lane. Old jobs default to NORMAL. |
| Rate limit | Share queue limits across workers in Redis. Throttling must not consume attempts. |
| Cron | Six fields, explicit time zone and unique identity per scheduled instant. Concurrent schedulers cannot duplicate a firing. |
| Operations | Document SDK reuse, permissions, handover, backup, restore, limits and clean verification. |

Validate the target deployment separately before release. See the [production runbook](production.md).

## 20. Admission and live operations

- Separate deadline, renewal and heartbeat scheduling. Stop polling and drain active jobs within the grace period. Handlers must cooperate with interruption.
- Both platform and virtual workers adapt by default. Start at `TASKFLOW_CONCURRENCY` (4) with a floor of `TASKFLOW_MIN_CONCURRENCY` (1). Set `TASKFLOW_ADAPTIVE=false` for fixed capacity. Reserve a permit before reading new work or reclaiming pending work.
- A dedicated controller samples process CPU, peak active handlers, timeouts, Redis latency and explicit handler overload once a second. Halve admission on pressure and let active jobs drain. Recover gradually after two healthy windows with demand. `Jobs.DownstreamOverloaded` follows the existing retry and DLQ policy. See [ADR 008](decisions/ADR-008-concurrency-model.md).
- Worker heartbeats expose the minimum, current limit, maximum and last adjustment through HTTP, SSE and STOMP. The dashboard shows current and maximum capacity. Active jobs may temporarily exceed the new limit during drain.
- All producers of a queue must agree on `TASKFLOW_MAX_OUTSTANDING` (default zero). Redis checks duplicates first, then counts ready, pending, scheduled and retry work. A full queue returns HTTP 429 or SDK `Jobs.QueueFull`.
- The dashboard at `/ops/index.html` uses SSE with `ops.read` for queue and worker data. Tracking one job requires `jobs.read`. STOMP at `/ws/ops` requires `ops.read` on upgrade and supports subscriptions and session-specific refresh. Snapshots may skip intermediate states. Redis remains authoritative.
- With an installed OpenTelemetry SDK or Java agent, propagate W3C traceparent between submission and execution attempts. Exclude payloads, tokens and baggage from TaskFlow span attributes.
- The [multi-producer load test](benchmarks/README.md) checks distinct job IDs and terminal outcomes, retries, p95 and p99. Repeat it on the deployment topology before setting limits. See the [diagrams](diagrams/TaskFlow.en.pdf).

## 21. Release rehearsal

Exercise the separately packaged consumer with all three Docker images. Check JWT permissions, CSV contents, queued work across a Redis restart, deduplication and a separate RDB restore. During a Redis outage the running API must report 200 for liveness and 503 for readiness, aggregate health and valid authenticated submissions. See the [runbook](production.md).

Stop the worker and enqueue one job before the snapshot and one after it. After an orderly restart with AOF, both jobs must remain queued and finish when the worker returns. Restoring only the snapshot into a second Redis instance must recover the first job and its idempotency mapping and exclude the later job.

## 22. Release 0.1.0

- Verify the versioned Maven archive with an independent Java 21 producer, CycloneDX component inventory and SHA-256 checksums. Keep test dependencies outside runtime modules. See [release instructions](release.md).
- Verify HTTPS, Redis TLS with hostname validation, per-service ACLs and mounted credentials. Keep three Sentinel names and the failed data node address resolvable during failover. Kill the primary after confirming replica visibility and check automatic reconnection of all roles, preserved jobs, duplicate submission and new scheduled work.
- Exercise PostgreSQL inventory reservations through two workers. Compare receipts, stock, reservations and terminal job states under concurrent duplicates, rollback and a lost acknowledgement. The receiving application owns its business key, database transaction and service objectives.
