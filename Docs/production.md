# TaskFlow deployment runbook

This release supports an authenticated HTTP boundary, trusted Java clients, one distributed Redis namespace per application and planned single-writer handover. The repository tests local infrastructure. A deployment owner must supply credentials, network controls, reliable storage and recovery objectives. Do not use compose.demo.yml for a public endpoint.

## 1. Build and reuse

Use Java 21, Maven 3.9.x, Node 24, OpenSSL 3 and local Docker with Linux containers. Run these commands from the root. [Đánh giá triển khai](production-readiness.vi.md) records the local checks and remaining deployment work.

```sh
mvn clean install
node scripts/check-auth.mjs
node scripts/demo.mjs
mvn -f samples/consumer/pom.xml clean package
node scripts/check-release.mjs
node scripts/check-ha.mjs
```

To keep other projects' Maven caches untouched, pass `"-Dmaven.repo.local=ABSOLUTE_PATH_TO_TASKFLOW/.tools/repository"` to both Maven commands. Replace the placeholder with the real absolute path. The [standalone example](../samples/consumer/pom.xml) imports dependency management, declares taskflow-sdk and provides a runtime logger. See [installing and verifying 0.1.0](release.md).

The [release rehearsal](../scripts/check-release.mjs) builds all three runtime targets. It uses disposable credentials, a private test network and loopback host ports. It submits reports through authenticated HTTP and the packaged Java consumer, stops the worker and Redis, checks probes and submission failures, restarts Redis, drains outstanding jobs and checks a separate snapshot restore. It removes only its own containers, volumes and network. The CSV directory is temporary. This test does not establish report storage durability, abrupt power-loss behavior, production recovery objectives or readiness of a separate deployment.

### Deployment images

```sh
docker build --target api -t taskflow-local/api:candidate .
docker build --target scheduler -t taskflow-local/scheduler:candidate .
docker build --target report-worker -t taskflow-local/report-worker:candidate .
docker build --target redis-store -t taskflow-local/redis:candidate .
```

Build from freshly verified artifacts. Runtime UID and GID are 10001. Mount a writable temporary directory for the JVM, read-only config and key files, and a shared writable /reports volume for the sample worker. Use a read-only root filesystem, drop capabilities, set CPU and memory limits with native memory headroom, and allow the shutdown grace period plus Redis timeout. Replace the example worker with your handler module for a real application. Keep management ports private.

## 2. Authentication and isolation

Use a secret manager to supply read-only mounts. For example, the following values are paths in a container. Provide a different Redis URI file for each role. Use the SSL settings only on the API, the metrics token only on the worker and scheduler, and the Sentinel settings only for Sentinel.

```properties
TASKFLOW_REDIS_REQUIRE_TLS=true
TASKFLOW_REDIS_CA_FILE=/run/secrets/ca.pem
TASKFLOW_REDIS_URI_FILE=/run/secrets/redis-uri
TASKFLOW_SENTINEL_USER=lookup
TASKFLOW_SENTINEL_PASSWORD_FILE=/run/secrets/discovery
TASKFLOW_METRICS_TOKEN_FILE=/run/secrets/metrics
SERVER_SSL_ENABLED=true
SERVER_SSL_CERTIFICATE=file:/run/secrets/api.pem
SERVER_SSL_CERTIFICATE_PRIVATE_KEY=file:/run/secrets/api.key
```

Use a single line per secret. Direct and file variants conflict. A missing or blank mount fails startup. Restart roles after rotation and validate them before revoking old credentials. Supplying the CA file requires TLS. TaskFlow rejects disabled peer checks. Keep metrics on a private interface behind a TLS proxy. Use a certificate whose SAN covers the address clients use. Provision JWT verification separately.

The [ACL template](../deploy/redis/service-users.acl.template) is for dedicated standalone or Sentinel data nodes. Render NAMESPACE as the exact application namespace and each SHA256 placeholder as the hex digest of a different random password. Restrict namespace values to the TaskFlow name format. Install the same identities on all data nodes. The template covers service accounts only. Provision separate administration, replication and Sentinel identities before disabling default access. Grant the Sentinel lookup user PING, HELLO, CLIENT SETINFO and SENTINEL GET-MASTER-ADDR-BY-NAME. Cluster deployments need hash-tagged key patterns and topology permissions. Never grant untrusted clients direct script access.

- Set TASKFLOW_REDIS_URI to your secret-managed Redis connection string. Use rediss with verified certificates on private networks, Redis ACLs and firewall rules. Do not put credentials in a tracked file or command line. The SDK, administration CLI and worker are trusted Redis clients. HTTP scopes do not constrain direct Redis access.
- Use a separate namespace and credential boundary for each trust domain. Callers with jobs.read can read statuses across the configured application. Scope checks do not implement per-user ownership. Do not expose a shared application to unrelated tenants.
- The API defaults to TASKFLOW_AUTH_MODE=jwt. Set TASKFLOW_JWT_ISSUER to the exact issuer, TASKFLOW_JWT_AUDIENCE to the intended audience, and TASKFLOW_JWT_PUBLIC_KEY to a mounted X.509 SubjectPublicKeyInfo PEM file for an RSA signing key of at least 2048 bits. Keep the private key at your identity provider. The static decoder expects RS256 and a valid expiry. Keep node clocks synchronized. Rotate keys by coordinating token issuance and a rolling restart. This release does not fetch remote JWKS.
- Terminate TLS at a trusted gateway or configure Spring Boot TLS directly. Restrict access to the internal listener, cap requests at the proxy and apply caller quotas. Dispatch limits do not rate-limit HTTP clients.
- Only the local demo sets TASKFLOW_AUTH_MODE=demo. This disables authentication. Never enable that setting in a production deployment.

| Route | Required bearer token scope |
| --- | --- |
| POST /api/v1/jobs and /api/v1/jobs/scheduled | jobs.write |
| GET /api/v1/jobs/{id} | jobs.read |
| GET /api/v1/workers, /api/v1/queues/{queue}/stats and /actuator/prometheus | ops.read |
| GET /actuator/health, /actuator/health/liveness and /actuator/health/readiness | No token, restrict at the network boundary |

Use `/actuator/health/liveness` for API process restarts. Use `/actuator/health/readiness` for traffic routing. With the API running and Redis unavailable, expect 200 from liveness and 503 from readiness and aggregate health. The Redis check also rejects a standby region. Readiness does not validate scheduler or worker capacity, available memory or external effects. Monitor queue age, rejected work and worker heartbeats separately. Worker and scheduler management servers expose only the aggregate health path.

Workers and schedulers expose no listener unless TASKFLOW_METRICS_PORT is positive. When enabled outside demo mode, pass a separate randomly generated TASKFLOW_METRICS_TOKEN of at least 32 characters. Scrape with an Authorization Bearer header over a private protected link. Their basic health endpoints remain unauthenticated.

## 3. Storage and cluster topology

Use Redis 7.4 with Streams, ACLs, persistence, sufficient memory, noeviction and monitored replication. Configure identical mode, namespace and queue settings for all roles. Scripts require access to Redis scripting, INFO memory, TIME, stream groups, hashes, strings, lists, sets, sorted sets and expiry. Permit only trusted processes to invoke them. Verify operator commands separately.

- Standalone is the default. It retains existing keys such as taskflow:jobs:ID.
- For Sentinel leave mode at standalone and put a URI in the secret mount using the form `rediss-sentinel://ROLE:ENCODED_PASSWORD@snt1:26379,snt2:26379,snt3:26379?sentinelMasterId=queue`. Use three independent fault domains and a quorum of two. Keep node names resolvable after process loss and verify failover from every client subnet. The [drill](../scripts/check-ha.mjs) uses a stable host mapping for a stopped container. It verifies an already replicated write. [Sentinel replication is asynchronous](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/). Reconcile uncertain submissions from an application outbox and protect receiver effects. Use [TLS](https://redis.io/docs/latest/operate/oss_and_stack/management/security/encryption/) for replication and discovery too.
- Set TASKFLOW_REDIS_MODE=cluster and supply comma-separated seed URIs in TASKFLOW_REDIS_URI. Percent-encode commas inside credentials. Lettuce refreshes topology on redirects and periodically. All advertised node addresses and certificates must be reachable by clients.
- Each cluster namespace uses one hash tag, for example {billing}:jobs:ID. One slot keeps multi-key transitions atomic. Distribute independent namespaces across slots. This does not scale one busy queue across multiple primaries.
- A mode change does not move old keys. Drain old work, back up and reconcile deduplication windows before a cutover. The priority extension keeps the original stream for NORMAL. Stop old consumers and schedulers before enabling the new lanes. Allow older grants to drain or expire. Never run the old, region-unaware runtime after enabling regional fencing.
- Review memory pressure, oldest pending work, stale completions, DLQ growth, CPU, disk fsync, replication lag and reconnects. Configure alerts for actual service objectives. Redis admission begins rejecting new work around 90% of the configured memory budget.

## 4. Controlled handover between regions

Use a shared authoritative deployment or a managed replication topology with a single writable endpoint. Independent writable Redis deployments cannot fence each other. The regional guard is an application safety measure, not an infrastructure consensus service. Restrict region administration to operators with separate credentials and a change window.

1. Configure TASKFLOW_REGION on every role and direct client, for example east or west. With regional mode configured and no active record, writes are closed. On the initial writer only, run `node scripts/taskflow.mjs activate none`. Record the returned token, for example east:1. Check it with `node scripts/taskflow.mjs region show`.
2. Before planned handover, stop ingress, drain work and suspend scheduling. On the current writer, run `node scripts/taskflow.mjs fence east:1`. Save the returned barrier, for example !fenced:2. Workers cannot complete or renew while fenced. Quiesce any external effects.
3. Confirm the destination replica has the exact barrier and required data. Verify persistence, replication offsets and the infrastructure write fence on the source. If any check fails, stop. Never promote solely on a timeout.
4. For a replicated topology, promote using the provider's controlled procedure and change routing. A shared authoritative endpoint only needs the application handover. With TASKFLOW_REGION=west, run `node scripts/taskflow.mjs activate '!fenced:2'` on the authorized writer. Check west:3, readiness, pending entries and duplicate protection before reopening ingress. A standby process can read state but must not accept traffic.
5. For failback, resynchronize the old database before repeating the process in reverse. Never restore a stale authority key as a shortcut. Isolate a failed primary from clients before unplanned promotion and reconcile lost writes against an independent ledger.

The local handover test waits for replication and promotes a real replica. The cluster test uses three primaries. They are separate tests. No cross-region WAN latency, production failover automation or zero-data-loss claim is implied. Asynchronous failover can lose acknowledged writes and roll back fencing state.

## 5. Scheduling, fairness and deadlines

- Add `"priority":"HIGH"`, NORMAL or LOW to a job. The weighted cycle is 6:3:1 under continuous backlog. Redis shares the cursor across workers. Empty lanes are skipped. FIFO applies to initial delivery within a lane, not completion order. Retries and replays preserve priority.
- Run `node scripts/taskflow.mjs limit default 50` for up to 50 dispatches per rolling second across consumers of default. Zero disables it. Redis counts successful delivery transfers including recovery. A denied poll consumes no handler attempt. Rate changes do not cancel in-flight jobs.
- Set TASKFLOW_TIMEOUTS on workers to a JSON object such as `{"report.generate":90000,"email.send":5000}`. Up to 128 entries, 50 through 86400000 ms. Other handlers use TASKFLOW_TIMEOUT_MS. The grant includes the selected deadline. Java interruption is cooperative.
- Set TASKFLOW_CRON_FILE on schedulers to an absolute path matching [cron.example.json](../scripts/cron.example.json). Use unique names per queue, a named time zone and Spring six-field schedules including seconds. Keep the file identical across replicas. The scheduler samples Redis time, atomically advances the last occurrence with job creation, and ignores stale contenders. Do not combine cron with delay or a producer key. It checks the current second at first start. After a gap it emits only the latest missed occurrence within 60 seconds. Schedule definitions are loaded on restart. Use a new name when replacing schedule identity.
- Run a scheduler for every active queue even if no cron file is configured. Retry promotion and DLQ cleanup rely on it.

## 6. External effects

Use context.effectKey() across redelivery and DLQ replay. It defaults to the first job ID. For independently submitted jobs representing one business action, use a domain key such as the invoice ID, including tenant and operation. Preserve receipts for the full retry and replay horizon.

For external HTTP calls pass a stable key using the provider's idempotency mechanism and reconcile uncertain responses. For JDBC, provision [receipts.sql](../scripts/receipts.sql) in the same database as the effect, with the operation/key pair as its only unique constraint. JdbcEffects.once requires a fresh auto-commit connection and SQLSTATE 23505 on duplicate receipt. The bundled test uses H2 in PostgreSQL mode. Verify your actual database, pool and migration before deployment.

```java
JdbcEffects.once(dataSource, "invoice.post", context.effectKey(), tx -> {
    try (var statement = tx.prepareStatement("INSERT INTO journal(invoice_id) VALUES (?)")) {
        statement.setLong(1, invoiceId);
        statement.executeUpdate();
    }
});
```

Do not call external services inside the callback. The receipt and effect must commit or roll back in the same transaction. Use a transactional outbox for outgoing events. Neither this helper nor Redis can guarantee exactly-once arbitrary side effects.

## 7. Release checks and rollback

1. Run the full integration suite and authentication checks. Verify backups, key rotation, scope isolation, quotas and certificates in staging. Run representative soak tests and measure recovery point and time objectives.
2. Take an encrypted, consistent provider snapshot or Redis-native backup of every shard, including the authority record. Back up the report volume and business ledger separately. Record offsets and the deployment version.
3. Restore into an isolated network with workers and producers disabled. Verify scheduling cursors, TTLs, pending entries, receipts and DLQ references. Fence previous writers before enabling a restored namespace. Reconcile uncertain jobs and external effects before replay.
4. On a failed release stop admissions, drain or fence, and revert to a compatible image. Roll back storage only under the restore procedure. An older binary cannot safely process new priority lanes or honor regional fencing.

References: [Redis Cluster consistency](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/), [Redis script key declaration](https://redis.io/docs/latest/develop/programmability/eval-intro/), [Spring JWT validation](https://docs.spring.io/spring-security/reference/servlet/oauth2/resource-server/jwt.html), [Spring cron syntax](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/scheduling/support/CronExpression.html).

## 8. Live operations

The static shell at `/ops/index.html` contains no queue data. Supply an access token with `ops.read` in JWT mode. Add `jobs.read` to watch an individual job. The console keeps the token in page memory and uses an Authorization header. Disconnect clears the counters and token. Use HTTPS and disable proxy buffering on event streams. Keep demo mode local.

| Transport | Request | Behavior |
| --- | --- | --- |
| SSE | GET /api/v1/ops/events | TASKFLOW_QUEUE, counts and up to 100 matching workers from the latest 1,000 |
| SSE | GET /api/v1/jobs/{id}/events | Requires jobs.read. Closes after a terminal status. Missing IDs return 404 |
| STOMP 1.2 | /ws/ops | Send the ops.read bearer token during the HTTP upgrade. Use SSE for browsers that cannot set upgrade headers |

SSE emits JSON `snapshot` events roughly every two seconds. The API caches the overview for one second. Snapshots can skip intermediate states. Reconnect with a fresh token on expiry and reconcile against GET job status. Per API instance, the limits are 64 SSE viewers and 64 WebSocket sessions. Each session lasts up to five minutes or JWT expiry. Limit connections and message rates at the gateway.

STOMP clients set the subscription ID to the exact destination. Subscribe to `/topic/overview` for counts, `/topic/workers` for heartbeats or `/app/snapshot` for a single combined response. To request updates, subscribe to `/user/queue/snapshot`, then SEND an empty frame to `/app/refresh`. Only that session receives the reply. Other client sends are rejected. See [CheckSocket](../scripts/CheckSocket.java). Run `node scripts/check-auth.mjs` after packaging with JDK 21, Node 20+ and Docker. The last negative test intentionally logs a rejected SEND.

## 9. Worker tuning and traces

- Set `TASKFLOW_MAX_OUTSTANDING` consistently on all producers including the API, SDK, replay tools and scheduler. Lua checks duplicates before counting ready, pending, scheduled and retry work. Zero disables this per-queue limit. Older or differently configured writers can bypass it. Reserve space for future jobs and monitor Redis memory separately.
- On HTTP 429, honor Retry-After (one second minimum), add jitter and reuse the idempotency key. The SDK throws `Jobs.QueueFull`. Cron stops admission for that tick and continues promoting due work. Monitor `taskflow_admission_rejected_total`.
- Workers now adapt by default. Set `TASKFLOW_ADAPTIVE=false` before upgrading to retain fixed intake. Use `TASKFLOW_MIN_CONCURRENCY` (default 1) and `TASKFLOW_CONCURRENCY` (default 4) with 1 ≤ minimum ≤ maximum ≤ 1024. An equal minimum and maximum fixes the limit. Choose the maximum against the downstream budget across **all replicas**. Eight workers at four permits can run 32 handlers. The queue rate limit and outstanding count remain separate controls.
- The Java constructor `new Worker.Options(8, true, 60000, 10000, 10000, true, 2)` explicitly sets a two-to-eight range. The existing five-argument constructor reads the adaptive settings from the environment. The limit applies to `Worker.run()` including reclaim. Calling `execute(lease)` directly with an externally granted lease leaves admission and timers to the caller.
- A saturated dependency can signal `throw new Jobs.DownstreamOverloaded()` from its handler. This consumes the current attempt, sets the sanitized reason `downstream_overloaded` and uses normal retry or DLQ handling. Generic retryable errors do not reduce concurrency on their own. Protect non-idempotent effects with `effectKey`.
- Follow `taskflow_worker_capacity` against `taskflow_worker_capacity_min`, `taskflow_worker_capacity_max` and `taskflow_worker_active`. Counters `taskflow_capacity_{cpu,redis,timeout,downstream,recovery}_total` appear on the first corresponding limit change. Use one RedisStore per worker for separate gauges. Each worker's own permit count is independent. Heartbeats update every five seconds. The dashboard can miss short adjustments. Old workers show a dash. See [ADR 008](decisions/ADR-008-concurrency-model.md) for thresholds and recovery rules.
- Deadlines run on a dedicated timer. Up to 16 threads renew leases. Heartbeat runs separately. Redis access still shares a connection and outages can invalidate leases. Check `taskflow_lease_renew_duration_seconds`, timeouts and recoveries. Allow at least the grace period plus Redis command timeout on shutdown. Handler interruption is cooperative.
- Install a configured global OpenTelemetry SDK before opening TaskFlow, or attach a configured Java agent to each producer and worker. The application controls sampling and export. Producer and consumer spans include child spans for Redis scripts when recording. Only W3C traceparent is propagated, with the trace ID retained for lookup. No exporter ships with the runtime. The integration test uses an in-memory exporter. Verify collector delivery and redaction in staging.
