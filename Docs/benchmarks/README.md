# Local benchmark

Run `mvn clean verify` and then `node scripts/benchmark.mjs results.csv` with Java 21 on PATH and Docker running. The script starts a disposable Redis instance, then runs the benchmark on the host. Change TASKFLOW_BENCH_JOBS to vary the sample size. Run multiple times with separate output paths before making capacity decisions.

## Environment for results.csv

- Windows 11, Core i5-12450HX, 12 logical processors, 29,758,447,616 bytes physical RAM.
- Temurin 21.0.13.1, Maven 3.9.11. Docker Engine 29.8.2 reports 12 CPUs and 14,504,697,856 bytes. Redis 7.4.12 Alpine, loopback TCP, AOF every second, 128 MiB maxmemory and noeviction.
- Each worker is a JVM with 24 MiB initial heap, 96 MiB maximum heap, two visible processors and four execution permits. Compare platform and virtual threads with identical limits. The driver adds workers cumulatively within each mode. Each mode has a distinct namespace.
- Each cell includes 32 unmeasured warm-up jobs and 160 measured jobs. One synchronous producer submits ascending JSON integers. Workloads are an empty handler, a 10 ms sleep, or 500,000 iterations of a deterministic integer recurrence. One attempt, no injected errors. Each read reserves one slot.

## Interpretation

Wall time spans submission through client observation of every terminal status. Throughput includes status reads. Latency percentiles use nearest rank for Redis creation-to-completion timestamps in milliseconds. Queue and execution times are arithmetic means. Worker CPU is the sum of process CPU deltas. Heap and platform thread counts are end snapshots summed across worker JVMs. Virtual threads are not counted by ThreadMXBean. Redis CPU includes INFO sampling and memory includes retained jobs from preceding cells.

This short sequential run measures the whole local pipeline. The single producer, loopback round trips, JVM warm-up and shared CPU can limit throughput. More workers can add overhead once the handler is no longer the bottleneck. Avoid inferring sustained capacity, maximum throughput, or a universal thread-mode winner from one sample per cell.

The two recovery JSON files are captured separately from the JUnit fixture. They are functional checks, not part of the timing matrix.

## Measured runs

The first two runs predate section 19 (weighted polling, cluster-aware routing and JWT). Remeasure on the intended topology before making capacity decisions.

[Phase 7](results.csv) is the baseline. [Phase 8](release.csv) adds the Lua script cache, admission headroom and pause check. Both runs use the same settings. Each file covers 24 cases and 3,840 measured jobs without retries or failures. The short runs vary, so changes cannot be attributed to any single modification. In the second run the I/O case with platform threads measured 157.47, 289.55, 459.59 and 428.57 jobs/s for 1, 2, 4 and 8 workers. The four-worker p95 was 42 ms. The eight-worker p95 was 29 ms, despite lower observed throughput.

## Section 19

[extension.csv](extension.csv) repeats the matrix on the updated worker with weighted dispatch and script key declaration, using standalone Redis, all NORMAL jobs and no configured rate limit. The driver goes directly to Redis. It does not measure HTTP, JWT validation, cluster failover or inter-region latency. All 3,840 measured jobs completed without retries. For I/O, four virtual-thread workers measured 442.54 jobs/s with p95 93 ms. Eight measured 407.65 jobs/s with p95 51 ms. These are short local observations, not deployment targets.

## Multi-producer bursts

After packaging run `node scripts/benchmark.mjs stress.csv --stress`. Set `TASKFLOW_BENCH_JOBS` to 100000 for the larger run. The default in this mode is 10000. `TASKFLOW_BENCH_PRODUCERS` accepts 1 to 64 concurrent producers. The driver checks distinct job IDs and successful terminal states.

| Jobs per mode | Threads | Jobs/s | p95 (s) | p99 (s) | Mean queue (s) | Retries / failed |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| [10,000](stress-10k.csv) | Platform | 419.08 | 15.029 | 15.666 | 7.832 | 0 / 0 |
| 10,000 | Virtual | 416.36 | 15.840 | 16.541 | 8.286 | 0 / 0 |
| [100,000](stress-100k.csv) | Platform | 435.17 | 157.081 | 163.768 | 80.979 | 0 / 0 |
| 100,000 | Virtual | 424.65 | 161.236 | 167.990 | 83.473 | 0 / 0 |

Eight concurrent producers shared a Lettuce connection. Four worker JVMs each had four fixed permits. Each I/O handler sleeps 10 ms. Redis used a dedicated loopback container with 768 MiB maxmemory and AOF. The two modes ran sequentially with distinct namespaces. Redis retained the first mode's keys during the second. Adaptive mode, admission limits, HTTP and external trace export were off. Each cell is one run on a shared development machine.

At 100,000 jobs the average execution time was under 23 ms, but queue wait exceeded 80 seconds. If a service cannot tolerate that wait, bound the backlog and slow the producer on 429. Remeasure with real handler costs and arrivals before choosing a limit. These tests do not establish production capacity or a sustained latency guarantee.

### Adaptive admission

[Earlier adaptive run](adaptive-10k.csv) measured 400.58 jobs/s for platform threads and 409.99 jobs/s for virtual threads. Both completed without retries or failures. This run predates the current controller and Redis script changes.

### Current controller

The following runs used the same build, with eight producers, four worker processes, a four-permit ceiling and 10,000 jobs per row. Fixed and adaptive admission each started with a separate Redis container. Within a container the platform and virtual runs used separate namespaces. Run `node scripts/benchmark.mjs comparison.csv --stress` with `TASKFLOW_ADAPTIVE=false` and again with `true`, using a different output path. Leave `TASKFLOW_MIN_CONCURRENCY` at 1.

| Admission | Threads | Jobs/s | p95 (s) | p99 (s) | Retries / failed |
| --- | --- | ---: | ---: | ---: | ---: |
| [Fixed](controller-false.csv) | Platform | 433.49 | 14.400 | 15.049 | 0 / 0 |
| Fixed | Virtual | 446.75 | 14.804 | 15.470 | 0 / 0 |
| [Adaptive](controller-true.csv) | Platform | 445.05 | 14.025 | 14.640 | 0 / 0 |
| Adaptive | Virtual | 428.49 | 14.549 | 15.176 | 0 / 0 |

Each cell represents one local burst of simulated I/O. Platform throughput rose about 2.7% and virtual throughput fell about 4.1% in this sample. These results do not establish a universal throughput improvement. The controller defaults to adaptive for its response to pressure. The separate Redis integration test exercises a saturated dependency, checks the reduced intake and verifies recovery and retry. The timing matrix alone cannot show whether the controller changed limits during a run.
