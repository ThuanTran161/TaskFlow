# ADR-001 — Use Redis Streams for ready work

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

A producer can submit before any worker starts. A worker may die between reading a job and recording its outcome.

## Alternatives

A destructive List pop loses the handoff record. A separate processing list requires a matching ownership protocol.

## Decision

Create one group per logical queue from 0-0 with MKSTREAM. Give each process a unique consumer name. Read with XREADGROUP and use the pending list for recovery. Keep delayed work in a sorted set until due.

## Consequences

The group distributes deliveries without tracking business success. XACK clears pending status only. Before adding a second group, revisit the single-group deletion policy in ADR-007.

## Verification

Submit before creating the group. Verify the job becomes pending on first read and remains reclaimable after a worker crash.
