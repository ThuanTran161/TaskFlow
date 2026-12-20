package io.github.thuantran161.taskflow.examples;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public final class Benchmark {
  private Benchmark() {}

  private static volatile long sink;
  private static final int N = Integer.getInteger("jobs", 160);
  private static final int PRODUCERS = Integer.getInteger("producers", 1);
  private static final boolean STRESS = Boolean.getBoolean("stress");
  private static final String URI = System.getenv("TASKFLOW_REDIS_URI");
  private static final com.sun.management.OperatingSystemMXBean OS =
      (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
  private static final String HEADER =
      "mode,workers,workload,jobs,wall_ms,jobs_per_sec,p50_ms,p95_ms,p99_ms,avg_queue_ms,avg_run_ms,retries,failed,worker_cpu_ms,worker_heap_bytes,threads,redis_cpu_ms,redis_memory_bytes";

  private static void child(String namespace, boolean virtual) throws Exception {
    var registry =
        new TaskRegistry()
            .register("noop", Integer.class, (n, c) -> {})
            .register("io", Integer.class, (n, c) -> Thread.sleep(10))
            .register(
                "cpu",
                Integer.class,
                (n, c) -> {
                  long value = n + 1;
                  for (int i = 0; i < 500000; i++)
                    value = 6364136223846793005L * value + 1442695040888963407L;
                  sink = value;
                });
    var input = new BufferedReader(new InputStreamReader(System.in));
    try (var redis = new RedisStore(URI, namespace);
        var worker =
            new Worker(
                redis, registry, "bench", new Worker.Options(4, virtual, 30000, 1000, 5000))) {
      Thread.startVirtualThread(worker::run);
      while (input.readLine() != null) {
        var runtime = Runtime.getRuntime();
        System.out.printf(
            "PROFILE %d %d %d%n",
            OS.getProcessCpuTime(),
            runtime.totalMemory() - runtime.freeMemory(),
            ManagementFactory.getThreadMXBean().getThreadCount());
      }
    }
  }

  private record Child(Process process, BufferedReader output) implements AutoCloseable {
    static Child start(String ns, boolean virtual) throws IOException {
      var process =
          new ProcessBuilder(
                  Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                  "-XX:ActiveProcessorCount=2",
                  "-Xmx96m",
                  "-Xms24m",
                  "-cp",
                  System.getProperty("java.class.path"),
                  Benchmark.class.getName(),
                  ns,
                  Boolean.toString(virtual))
              .redirectError(ProcessBuilder.Redirect.INHERIT)
              .start();
      return new Child(process, process.inputReader());
    }

    long[] sample() throws IOException {
      process.getOutputStream().write(10);
      process.getOutputStream().flush();
      String line;
      while ((line = output.readLine()) != null) {
        if (line.startsWith("PROFILE "))
          return Arrays.stream(line.substring(8).split(" ")).mapToLong(Long::parseLong).toArray();
      }
      throw new IOException("Worker stopped");
    }

    public void close() {
      try {
        process.getOutputStream().close();
        if (!process.waitFor(4, TimeUnit.SECONDS)) process.destroyForcibly();
      } catch (IOException e) {
        process.destroyForcibly();
        throw new UncheckedIOException(e);
      } catch (InterruptedException e) {
        process.destroyForcibly();
        Thread.currentThread().interrupt();
      }
    }
  }

  private static long[] profile(List<Child> pool) throws IOException {
    long[] sum = new long[3];
    for (var child : pool) {
      var values = child.sample();
      for (int i = 0; i < 3; i++) sum[i] += values[i];
    }
    return sum;
  }

  private static double info(RedisCommands<String, String> commands, String key) {
    return commands
        .info()
        .lines()
        .filter(s -> s.startsWith(key + ":"))
        .mapToDouble(s -> Double.parseDouble(s.split(":")[1]))
        .findFirst()
        .orElseThrow();
  }

  private static double redisCpu(RedisCommands<String, String> commands) {
    return (info(commands, "used_cpu_sys") + info(commands, "used_cpu_user")) * 1000;
  }

  private static long pct(long[] times, double q) {
    return times[(int) Math.ceil(times.length * q) - 1];
  }

  private static void run(
      RedisStore store,
      List<Child> pool,
      RedisCommands<String, String> db,
      String kind,
      int n,
      String mode,
      PrintWriter out)
      throws Exception {
    var ids = new ArrayList<String>();
    long startCpu = profile(pool)[0];
    double redisStart = redisCpu(db);
    long start = System.nanoTime();
    if (PRODUCERS == 1) {
      for (int i = 0; i < n; i++)
        ids.add(store.submit(new Request(kind, i, "bench", 1, null, 0L)).jobId());
    } else {
      try (var producers = Executors.newVirtualThreadPerTaskExecutor()) {
        var batches = new ArrayList<Future<List<String>>>();
        for (int index = 0; index < PRODUCERS; index++) {
          int offset = index;
          batches.add(
              producers.submit(
                  () -> {
                    var batch = new ArrayList<String>();
                    for (int i = offset; i < n; i += PRODUCERS)
                      batch.add(store.submit(new Request(kind, i, "bench", 1, null, 0L)).jobId());
                    return batch;
                  }));
        }
        for (var batch : batches) ids.addAll(batch.get());
      }
    }
    if (ids.size() != n || new HashSet<>(ids).size() != n)
      throw new IOException("Submission count mismatch");
    var durations = new long[n];
    int count = 0, failed = 0, retries = 0;
    long queued = 0, execution = 0;
    for (var id : ids) {
      Status job;
      while ((job = store.status(id)).completedAt() == null) {
        if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(STRESS ? 900 : 90))
          throw new IOException("Timed out");
        Thread.sleep(2);
      }
      if (job.status() != State.SUCCEEDED) failed++;
      durations[count++] = job.completedAt().toEpochMilli() - job.createdAt().toEpochMilli();
      queued += job.startedAt().toEpochMilli() - job.createdAt().toEpochMilli();
      execution += job.completedAt().toEpochMilli() - job.startedAt().toEpochMilli();
      retries += job.attempt() - 1;
    }
    double elapsed = (System.nanoTime() - start) / 1e6;
    var end = profile(pool);
    Arrays.sort(durations);
    if (out != null) {
      out.printf(
          Locale.ROOT,
          "%s,%d,%s,%d,%.2f,%.2f,%d,%d,%d,%.2f,%.2f,%d,%d,%.2f,%d,%d,%.2f,%.0f%n",
          mode,
          pool.size(),
          kind,
          n,
          elapsed,
          n * 1000 / elapsed,
          pct(durations, .50),
          pct(durations, .95),
          pct(durations, .99),
          queued / (double) n,
          execution / (double) n,
          retries,
          failed,
          (end[0] - startCpu) / 1e6,
          end[1],
          end[2],
          redisCpu(db) - redisStart,
          info(db, "used_memory"));
      out.flush();
      if (out.checkError()) throw new IOException("Cannot save benchmark");
    }
    if (failed != 0) throw new IOException("Unexpected failures");
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 2) {
      child(args[0], Boolean.parseBoolean(args[1]));
      return;
    }
    if (URI == null || args.length != 1 || N < 1 || N > 100000 || PRODUCERS < 1 || PRODUCERS > 64)
      throw new IllegalArgumentException("Set TASKFLOW_REDIS_URI and pass output path");
    var client = RedisClient.create(URI);
    try (var db = client.connect();
        var out = new PrintWriter(Files.newBufferedWriter(Path.of(args[0])))) {
      out.println(HEADER);
      for (boolean virtual : new boolean[] {false, true}) {
        String ns = Jobs.id();
        var pool = new ArrayList<Child>();
        try (var store = new RedisStore(URI, ns)) {
          for (int size : STRESS ? new int[] {4} : new int[] {1, 2, 4, 8}) {
            while (pool.size() < size) pool.add(Child.start(ns, virtual));
            profile(pool);
            for (String kind : STRESS ? List.of("io") : List.of("noop", "io", "cpu")) {
              String mode = virtual ? "virtual" : "platform";
              run(store, pool, db.sync(), kind, 32, mode, null);
              run(store, pool, db.sync(), kind, N, mode, out);
            }
          }
        } finally {
          pool.forEach(Child::close);
        }
      }
    } finally {
      client.shutdown();
    }
  }
}
