
## Phase 1 - submit typed jobs over HTTP and execute on independent workers

Run mvn verify for Testcontainers coverage and node scripts/smoke.mjs after building for an independent API and worker. Only registered task types can execute.

## Phase 2 - deduplicate submissions and fence Redis completions

The namespace, application, queue and task type scope a key. Reuse with different canonical input returns 409. A repeated outcome for the same grant reconciles an uncertain reply.
