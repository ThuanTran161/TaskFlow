# ADR-008 — Reserve capacity before reading

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

A large intake buffer can age pending deliveries before execution begins. CPU, downstream connections and Redis capacity remain limited even with virtual threads.

## Alternatives

Unbounded executors hide overload. A single poll-and-run thread delays lease renewal for long handlers.

## Decision

Start with bounded execution. Reserve slots before reading or reclaiming, return unused slots, and isolate polling connections and renewal. Stop intake before draining. Compare bounded virtual threads against platform threads on matching loads.

## Consequences

Long-running handlers can occupy capacity after a timeout. Interrupt cooperatively and return a permit only once the local handler exits. Alert on stuck work.

## Verification

Block every handler, verify no further intake, check renewals and request graceful shutdown. Verify unfinished entries remain pending.
