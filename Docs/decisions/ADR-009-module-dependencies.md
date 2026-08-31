# ADR-009 — Keep domain contracts independent of runtime adapters

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

The Java SDK, HTTP API, scheduler and worker need consistent rules while remaining independently deployable.

## Alternatives

A single Spring Boot application couples workers to HTTP. A generic common module obscures ownership of storage contracts.

## Decision

Keep models, policies, ports and submission rules in core. Redis implements the ports. SDK, worker, scheduler and server wire core and Redis independently. Examples use SDK and the worker bootstrap. Verification dependencies remain test-scoped.

## Consequences

Each entry point has its own wiring. Add libraries only to the adapter that needs them. Optional handler verification must never become a production dependency.

## Verification

Maven checks reactor ordering. Enforcer rejects Spring, Lettuce and other TaskFlow modules in core. ModuleBoundariesTest checks direct module edges and verification scopes.
