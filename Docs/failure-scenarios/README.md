# Failure scenarios

Run from the checkout root with JDK 21, Maven 3.9.x, Node 20+ and Docker Compose. Use Linux containers. The demo and benchmark create their own disposable Redis instances.

| Experiment | Command | Evidence |
| --- | --- | --- |
| API and worker in separate JVMs | `node scripts/smoke.mjs` after building | A job submitted before the consumer group exists succeeds on attempt one |
| Recovery fixture | `mvn -pl taskflow-tests -am verify "-Dit.test=FlowIT#compareSinks"` | See taskflow-tests/target/recovery for the timeline and observations |
| Queue under failure | `mvn clean verify` | Failsafe runs FlowIT against a real Redis container |
| Report demo | `node scripts/demo.mjs` after building | 1,000 distinct IDs, successful terminal states, 1,000 CSV files, repeated attempts |
| Worker scaling | `node scripts/benchmark.mjs results.csv` after building | [Benchmark methodology](../benchmarks/README.md) |

## Success

```mermaid
sequenceDiagram
  participant P as Producer
  participant R as Redis
  participant W as Worker
  participant S as Report store
  P->>R: Submit through SDK or API
  R-->>P: Job ID
  W->>R: Read pending entry and request grant
  R-->>W: Execution version and payload
  W->>S: Publish report under stable job ID
  W->>R: Validate grant, record success, ACK and delete entry
```

## Retry and exhaustion

```mermaid
sequenceDiagram
  participant W as Worker
  participant R as Redis
  participant T as Scheduler
  W->>R: Record retry due time before ACK
  T->>R: Promote due job and remove schedule atomically
  W->>R: Request next grant
  R-->>W: Incremented attempt
  W->>R: On final failure record DLQ reference and ACK
```

The demo disables jitter, injects four failures and checks the final state after at least seven seconds. Production handlers should throw Jobs.PermanentFailure for known permanent errors. Other handler exceptions trigger retries. Interruption leaves work pending.

## Crash between publication and ACK

```mermaid
sequenceDiagram
  participant A as Worker A
  participant R as Redis
  participant B as Worker B
  participant S as Report store
  A->>S: Publish complete CSV
  Note over A: Process killed before ACK
  B->>R: XAUTOCLAIM after idle threshold
  B->>R: Verify expired lease and obtain next version
  B->>S: Attempt atomic publish under same job ID
  S-->>B: Already exists, compare content
  B->>R: Complete and ACK
```

The Compose demo waits for 12 publications on three saturated workers before killing one. The surviving workers must recover the abandoned entries. The sample uses atomic hard links on the shared reports volume. Filesystems without hard-link support need another sink. A crash during file creation can leave temporary files. DLQ replay creates a new job ID but keeps context.effectKey() for the original effect. Use a domain-level business key for separate submissions that represent one action.

## Optional handler check

The test-only RecoveryFixture accepts a factory, typed input, a stable submission key and a committed-effect counter. The test holds A's completion, lets B acquire the expired grant and rejects A before invoking B. The append-only control must detect two writes. A unique-key sink must produce one. Supply a real test sink and an independent probe when adapting this example. It cannot establish exactly-once behavior for a different downstream service.

## Scope of the evidence

The restart test restarts the Redis process with AOF and a stable endpoint while queued and pending entries exist. It exercises Lettuce reconnect. It does not emulate a datacenter outage. Repeated completion after a successful write models a lost response. The overload test checks that a handler ignoring interruption still consumes its permit. An application must impose its own network deadlines and react to interruption.
