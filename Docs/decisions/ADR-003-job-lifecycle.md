# ADR-003 — Track execution grants separately from delivery

Accepted for the Phase 0 design. Verification below describes the target behavior.

## Context

Pending entries describe transport ownership. Handler attempts can differ from the number of deliveries.

## Alternatives

Using the Redis delivery count would charge a worker crash before the handler obtained permission to run.

## Decision

Persist the state machine from section 6.4. Start at zero and increment attempt on each grant. A replacement grant also advances executionVersion. Reject transitions out of terminal states.

## Consequences

A crash immediately after the grant consumes one attempt. Expiry of the final grant closes the job according to the DLQ policy. Operators can distinguish transport retries from execution attempts.

## Verification

Crash before and after grant acquisition. Check the counters and ensure final expiry cannot grant another attempt.
