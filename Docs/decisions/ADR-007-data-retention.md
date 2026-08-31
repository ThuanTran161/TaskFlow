# ADR-007 — Bound completed data without expiring active jobs

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

Metadata, payloads and acknowledged entries otherwise accumulate. Eviction of live records would break recovery.

## Alternatives

A fixed TTL on every job can delete a scheduled job before its due time. Blind stream trimming can remove pending entries.

## Decision

Use a dedicated noeviction instance. Apply section 7.6 after terminal completion. Keep metadata through the dedupe window and protect replay payloads for seven days. With one group only, delete individual entries after successful ACK.

## Consequences

Admission must slow before memory exhaustion. Redis can refuse writes. Preserve pending work, reconcile uncertain outcomes and monitor rejected writes and cleanup lag.

## Verification

Run cleanup with a long schedule, pending delivery, expired completion and live DLQ reference. Verify that only eligible records disappear.
