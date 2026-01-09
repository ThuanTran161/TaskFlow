# ADR-008 — Reserve capacity before reading

Accepted. Updated for adaptive admission in both worker execution modes.

## Context

A large intake buffer can age pending deliveries before execution begins. CPU, downstream connections and Redis capacity remain limited even with virtual threads.

## Alternatives

Unbounded executors hide overload. A single poll-and-run thread delays lease renewal for long handlers.

## Decision

Reserve a local permit before reading or reclaiming. Return unused permits immediately after a poll cycle. Stop intake before draining. Keep control sampling, deadlines, heartbeat and renewal on separate timers. The Redis connection is shared. Keep the hard ceiling even with virtual threads.

Start at the configured maximum. Sample once a second and count the highest observed number of active handlers between samples. A full worker at the sampling instant also counts as saturated.

| Observation | Decision |
| --- | --- |
| Execution timeout, downstream overload, Redis error, lost renewal or slow Redis operation | Halve the limit down to the configured floor. Coalesce signals within a window |
| Process CPU at least 90% with saturation for two consecutive samples | Halve the limit and reset the hot sample count |
| Process CPU between 75% and 90% | Hold and reset recovery |
| Two consecutive healthy samples below 75% CPU, with demand in the current window and no drain debt | Add the larger of one or one quarter of the limit, rounding down and respecting the maximum |
| CPU unavailable | Continue using demand and pressure signals. Allow healthy recovery |

The Redis latency threshold for a poll cycle, grant, completion or renewal is the lesser of 500 ms and one third of the lease. CPU pressure alone cannot shrink an idle worker. Multiple signals cause at most one decrease per sample. The first explicit signal supplies the reason. Capacity changes affect future admissions only. A previously reserved delivery can still start. The semaphore can have negative available permits during drain.

## Consequences

Long-running handlers can occupy capacity after a timeout. Interrupt cooperatively and return a permit only once the local handler exits. Alert on stuck work.

## Verification

Exercise deterministic permit accounting, CPU spikes, missing CPU samples and short bursts. With real Redis, block renewals, force a dependency to reject a job, verify reduced pending intake, observe recovery through heartbeats and complete the retried job. Verify deduplication after an expired final attempt and in Redis Cluster.
