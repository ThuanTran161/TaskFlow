[Tiếng Việt](TASKFLOW_IMPLEMENTATION_SPEC.vi.md)

# TaskFlow --- Implementation Specification for Coding Agents

> **Project type:** Backend Infrastructure / Distributed Task Processing
> Framework\
> **Primary language:** Java 21\
> **Core infrastructure:** Redis Streams\
> **Build system:** Maven\
> **Deployment:** Docker Compose\
> **Status:** Revised design, pending implementation and verification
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

