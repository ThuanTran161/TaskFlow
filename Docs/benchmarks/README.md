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
