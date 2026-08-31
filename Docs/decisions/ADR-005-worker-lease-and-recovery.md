# ADR-005 — Fence completion by execution version

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

A paused worker can resume after a replacement starts. A process heartbeat alone cannot prove ownership of an individual job.

## Alternatives

Pending idle time alone may reclaim slow jobs. Worker identity alone cannot distinguish subsequent grants to the same process.

## Decision

Use Redis time. Match job, entry, worker, current version, RUNNING status and unexpired lease on every outcome. Refresh pending idle time during renewal. On XAUTOCLAIM, recheck ownership and restore a live owner or replace an expired grant atomically.

## Consequences

This rejects stale Redis writes. External systems still need stable keys or their own fencing. Renewal consumes Redis capacity and must continue while draining.

## Verification

Pause A until B owns a new grant. Reject all writes from A, including ACK. Separately exercise a pending transfer while A still holds a valid lease.
