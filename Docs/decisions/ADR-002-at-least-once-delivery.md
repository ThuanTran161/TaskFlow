# ADR-002 — Expect redelivery after an interrupted execution

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

Redis cannot atomically commit both a third-party side effect and the job outcome.

## Alternatives

Acknowledging before execution loses work on crash. Distributed transactions require cooperation from every external system.

## Decision

Record the outcome or retry intent before ACK in a guarded script. Allow redelivery under the configured attempt budget. Pass a stable business key to the handler.

## Consequences

A crash after writing a report can trigger a second invocation. The sink must enforce uniqueness. Availability, Redis persistence and attempt limits bound delivery guarantees.

## Verification

Pause a worker after the external write. Recover on another worker. Compare append-only and unique-key sinks as described in specification section 12.5.
