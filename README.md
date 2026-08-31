# TaskFlow

A Java 21 framework for distributing background jobs across independent workers using Redis Streams.

**Phase 0 · Build and infrastructure.** The Maven modules, dependency checks and local Redis environment are ready for development. Submission, job execution, scheduling and the HTTP API are planned. There is no application server to start yet.

[English specification](Docs/TASKFLOW_IMPLEMENTATION_SPEC.md) · [Đặc tả tiếng Việt](Docs/TASKFLOW_IMPLEMENTATION_SPEC.vi.md) · [Design decisions](#design-decisions)

## Verify the build

Use JDK 21 and Maven 3.9.x. The verified toolchain is Temurin 21.0.13.1 and Maven 3.9.11. The first build needs access to Maven Central. The Phase 0 Java checks run without Docker.

```sh
mvn --version
mvn clean verify
```

On Windows, `scripts\verify.cmd` runs the same build with a repository-local Maven cache. It selects the unpacked distributions in `.tools/jdk-21.0.13.1+2` and `.tools/apache-maven-3.9.11` when present and otherwise uses your environment. These local tools are ignored by Git. The script leaves the caller's Java and Maven settings unchanged.

The reactor builds a parent and eight modules. Maven Enforcer checks the toolchain, dependency convergence and core isolation. Compilation treats warnings as errors. JUnit checks module edges and test scopes. Surefire runs `*Test` during test. Failsafe is configured for future `*IT` integration tests during verify.

## Verify Redis independently

Use Docker with Linux containers and Compose v2 or newer. From the repository root, run the disposable check in PowerShell.

```powershell
docker compose config --quiet
.\scripts\verify-redis.ps1
```

The script compares the Compose image with Maven's test image, creates a uniquely named stack, checks the loopback port, health, AOF and memory settings, then writes a key and reads it after recreating the container. It removes that stack and its volume on exit. A clean recreation checks persistence across restart. It does not simulate sudden power loss.

For a persistent local instance, use these commands instead.

```sh
docker compose -p taskflow-dev up -d --wait redis
docker compose -p taskflow-dev port redis 6379
docker compose -p taskflow-dev exec -T redis redis-cli PING
docker compose -p taskflow-dev down
```

Expect `PONG`. The host port is assigned dynamically on 127.0.0.1. Copy `.env.example` to `.env` only to override defaults. Choose a distinct project name for each concurrent checkout. The final command preserves the named volume.

Redis 7.4.12 is pinned by digest in Compose and the parent POM. Update both together. This unauthenticated loopback setup is for trusted local development. AOF uses every-second fsync, so a crash may lose recent writes. The 128 MiB Redis memory budget uses noeviction. Writes may fail under pressure. Leave additional memory for the Redis process and persistence.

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

Runtime libraries will be added to their owning modules as features land. The planned handler recovery fixture is optional. No runtime module depends on the verification harness.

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

## Next milestone

Phase 1 will submit an immediate job, dispatch a typed handler in a separate worker and verify the transition from QUEUED through RUNNING to SUCCEEDED against a real Redis instance.
