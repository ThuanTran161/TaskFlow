# ADR-006 — Scope deduplication to a logical submission

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

A timeout can hide successful submission. Two unrelated applications may choose the same client key.

## Alternatives

Payload-only deduplication would suppress legitimate repeat work. Checking a key in a separate request leaves a race.

## Decision

Scope optional keys by namespace, application, queue and task type. Compare canonical input before generated timestamps. Atomically create the job and mapping or return its existing ID. Report conflicting input as HTTP 409.

## Consequences

Mappings occupy memory until their retention window ends. They protect submission only. DLQ replay uses its own request key and preserves originalJobId.

## Verification

Submit 100 identical concurrent requests and verify one job. Change the payload and expect conflict. Verify independence across applications.
