
## Phase 1 - submit typed jobs over HTTP and execute on independent workers

Run mvn verify for Testcontainers coverage and node scripts/smoke.mjs after building for an independent API and worker. Only registered task types can execute.

## Phase 2 - deduplicate submissions and fence Redis completions

The namespace, application, queue and task type scope a key. Reuse with different canonical input returns 409. A repeated outcome for the same grant reconciles an uncertain reply.

## Phase 3 - promote scheduled jobs and route exhausted retries to a dead letter stream

The scheduler promotes up to 64 due jobs per call using Redis time. Permanent failures go directly to the DLQ. Set TASKFLOW_JITTER=0 for deterministic delays.

## Phase 4 - bound intake and drain workers under deadline

Both platform and virtual executors acquire a slot before polling. A handler ignoring interruption keeps its slot until return. Shutdown stops intake and leaves unfinished deliveries pending.

## Phase 5 - renew execution grants and reclaim abandoned deliveries

A pending transfer is provisional. The start script verifies the PEL owner and expiry, restores a live owner or grants a replacement version. An expired final grant goes to terminal failure.

## Phase 6 - expose bounded operational metrics and retain terminal outcomes

Set TASKFLOW_METRICS_PORT to enable loopback monitoring on worker and scheduler. The API exposes Actuator. Worker records expire in 60 seconds. Job history retains the last 20 grants.
