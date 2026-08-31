# ADR-004 — Guard multi-key updates with bounded Lua scripts

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

Independent writes can leave a queued job without a delivery, or a retry with two schedules.

## Alternatives

Client-side optimistic transactions add retry round trips under contention. A simple pipeline provides no conditional isolation.

## Decision

Expose business operations through storage ports. Check key types, state, identifiers and authority before mutation. Perform the related updates and ACK together using section 7.5. Retain entry ID and version for reconciliation.

## Consequences

Runtime script errors can leave partial writes. Bound batches, surface inconsistencies and reconcile ambiguous replies before retrying. Revisit key placement before Redis Cluster support.

## Verification

Drop the reply after successful completion and retry the request. Assert that no later entry is ACKed. Exercise a wrong-type key before the first write.
