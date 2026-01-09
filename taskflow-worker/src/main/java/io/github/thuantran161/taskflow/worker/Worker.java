package io.github.thuantran161.taskflow.worker;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.JobTracing;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Admission.Reason;
import io.lettuce.core.RedisException;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Worker implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  public record Options(
      int capacity,
      boolean virtual,
      long timeout,
      long grace,
      long lease,
      boolean adaptive,
      int minimum) {
    public Options(int capacity, boolean virtual, long timeout, long grace, long lease) {
      this(
          capacity,
          virtual,
          timeout,
          grace,
          lease,
          adaptiveEnabled(),
          Integer.parseInt(System.getenv().getOrDefault("TASKFLOW_MIN_CONCURRENCY", "1")));
    }

    private static boolean adaptiveEnabled() {
      return switch (System.getenv().getOrDefault("TASKFLOW_ADAPTIVE", "true")) {
        case "true" -> true;
        case "false" -> false;
        default -> throw new IllegalArgumentException("TASKFLOW_ADAPTIVE must be true or false");
      };
    }

    public Options {
      if (capacity < 1
          || minimum < 1
          || minimum > capacity
          || capacity > 1024
          || timeout < 50
          || timeout > 86400000
          || grace < 0
          || grace > 300000
          || lease < 100
          || lease > 3600000) throw new IllegalArgumentException("Invalid worker limits");
    }

    public static Options configured() {
      var env = System.getenv();
      if (!java.util.Set.of("true", "false")
          .contains(env.getOrDefault("TASKFLOW_VIRTUAL", "false")))
        throw new IllegalArgumentException("TASKFLOW_VIRTUAL must be true or false");
      return new Options(
          Integer.parseInt(env.getOrDefault("TASKFLOW_CONCURRENCY", "4")),
          Boolean.parseBoolean(env.getOrDefault("TASKFLOW_VIRTUAL", "false")),
          Long.parseLong(env.getOrDefault("TASKFLOW_TIMEOUT_MS", "60000")),
          Long.parseLong(env.getOrDefault("TASKFLOW_GRACE_MS", "10000")),
          Long.parseLong(env.getOrDefault("TASKFLOW_LEASE_MS", "10000")));
    }
  }

  private final RetryPolicy retry = RetryPolicy.configured();
  private final String owner = Jobs.id();
  private final RedisStore store;
  private final TaskRegistry tasks;
  private final String queue;
  private final Options options;
  private final Admission slots;
  private final ExecutorService executor;

  private static ScheduledThreadPoolExecutor timer(String name, int size) {
    var timer =
        new ScheduledThreadPoolExecutor(
            size, Thread.ofPlatform().name("taskflow-" + name + "-", 0).daemon().factory());
    timer.setRemoveOnCancelPolicy(true);
    return timer;
  }

  private final ScheduledThreadPoolExecutor deadlines = timer("deadline", 1);
  private final ScheduledThreadPoolExecutor maintenance = timer("heartbeat", 1);
  private final ScheduledThreadPoolExecutor controller = timer("admission", 1);
  private final ScheduledThreadPoolExecutor renewals;
  private final int minimum;
  private final java.util.concurrent.atomic.AtomicInteger running =
      new java.util.concurrent.atomic.AtomicInteger();
  private final AtomicBoolean stopping = new AtomicBoolean();
  private volatile boolean forced;
  private volatile Thread poller;
  private final CountDownLatch pollingStopped = new CountDownLatch(1);

  public Worker(RedisStore store, TaskRegistry tasks, String queue) {
    this(store, tasks, queue, Options.configured());
  }

  public Worker(RedisStore store, TaskRegistry tasks, String queue, Options options) {
    this.store = store;
    this.tasks = tasks;
    this.queue = Jobs.name(queue);
    this.options = options;
    minimum = options.adaptive ? options.minimum : options.capacity;
    slots = new Admission(minimum, options.capacity);
    store.telemetry.capacity.set(options.capacity);
    store.telemetry.ceiling.set(options.capacity);
    store.telemetry.floor.set(minimum);
    renewals = timer("renew", Math.min(16, options.capacity));
    executor =
        options.virtual
            ? Executors.newVirtualThreadPerTaskExecutor()
            : Executors.newFixedThreadPool(
                options.capacity, Thread.ofPlatform().daemon().factory());
    store.ensureGroup(queue);
  }

  public void execute(Lease lease) {
    JobTracing.consume(lease, () -> handle(lease));
  }

  public int currentCapacity() {
    return slots.decision().limit();
  }

  private void observeRedis(long start) {
    if (System.nanoTime() - start
        >= TimeUnit.MILLISECONDS.toNanos(Math.min(500, options.lease / 3)))
      slots.congested(Reason.REDIS);
  }

  private void handle(Lease lease) {
    String outcome = "SUCCEEDED", error = "";
    long delay = 0;
    try {
      tasks.invoke(lease, RedisStore.JSON::readValue);
    } catch (InterruptedException stop) {
      JobTracing.result("INTERRUPTED");
      Thread.currentThread().interrupt();
      return;
    } catch (PermanentFailure bad) {
      outcome = "PERMANENT";
      error =
          switch (String.valueOf(bad.getMessage())) {
            case "Malformed payload" -> "malformed_payload";
            case "Unknown type" -> "unknown_type";
            default -> "permanent_failure";
          };
    } catch (Exception failure) {
      outcome = "RETRY";
      if (failure instanceof DownstreamOverloaded) {
        slots.congested(Reason.DOWNSTREAM);
        error = "downstream_overloaded";
      } else error = "handler_failure";
      delay = retry.delay(lease.context().attempt(), Math.random());
    }
    if (!forced && !Thread.currentThread().isInterrupted()) {
      long before = System.nanoTime();
      boolean accepted = store.finish(lease, outcome, error, delay);
      observeRedis(before);
      JobTracing.result(accepted ? outcome : "STALE");
    } else JobTracing.result("INTERRUPTED");
  }

  private void dispatch(Delivery delivery) {
    try {
      if (forced) return;
      long grantStart = System.nanoTime();
      var l = store.start(delivery, options.lease, options.timeout);
      observeRedis(grantStart);
      if (l == null || forced) return;
      var thread = Thread.currentThread();
      var live = new AtomicBoolean(true);
      var deadline =
          deadlines.schedule(
              () -> {
                synchronized (live) {
                  if (live.get()) {
                    thread.interrupt();
                    slots.congested(Reason.TIMEOUT);
                    store.telemetry.count("execution_timeouts");
                  }
                }
              },
              l.context().timeoutMs(),
              TimeUnit.MILLISECONDS);
      long period = options.lease / 3;
      var renewal =
          renewals.scheduleWithFixedDelay(
              () -> {
                if (forced || !live.get()) return;
                long before = System.nanoTime();
                try {
                  if (!store.renew(l, options.lease)) {
                    synchronized (live) {
                      if (live.get()) {
                        thread.interrupt();
                        slots.congested(Reason.REDIS);
                      }
                    }
                  }
                } catch (RedisException unavailable) {
                  slots.congested(Reason.REDIS);
                  LOG.warn("Lease renewal unavailable for {}", l.context().jobId());
                } finally {
                  long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - before);
                  observeRedis(before);
                  store.telemetry.duration("lease_renew", elapsed);
                }
              },
              period,
              period,
              TimeUnit.MILLISECONDS);
      long start = System.nanoTime();
      slots.running(running.incrementAndGet());
      store.telemetry.active.incrementAndGet();
      try {
        if (!forced && !thread.isInterrupted()) execute(l);
      } finally {
        running.decrementAndGet();
        store.telemetry.active.decrementAndGet();
        store.telemetry.duration(
            "job_execution", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        synchronized (live) {
          live.set(false);
        }
        deadline.cancel(false);
        renewal.cancel(false);
      }
    } catch (RuntimeException failure) {
      if (failure instanceof RedisException) slots.congested(Reason.REDIS);
      LOG.warn(
          "Pending delivery {} after {}", delivery.entry(), failure.getClass().getSimpleName());
    } finally {
      slots.release();
    }
  }

  public void run() {
    synchronized (this) {
      if (stopping.get()) return;
      if (poller != null) throw new IllegalStateException("Worker already started");
      startMaintenance();
      poller = Thread.currentThread();
    }
    try {
      poll();
    } finally {
      pollingStopped.countDown();
    }
  }

  private void startMaintenance() {
    if (minimum < options.capacity) {
      var bean = java.lang.management.ManagementFactory.getOperatingSystemMXBean();
      controller.scheduleWithFixedDelay(
          () -> {
            double load = -1;
            if (bean instanceof com.sun.management.OperatingSystemMXBean cpu) {
              try {
                load = cpu.getProcessCpuLoad();
              } catch (RuntimeException unavailable) {
                store.telemetry.count("cpu_sample_failures");
              }
            }
            int previous = currentCapacity();
            slots.sample(load, running.get());
            var decision = slots.decision();
            store.telemetry.capacity.set(decision.limit());
            if (previous != decision.limit()) {
              store.telemetry.count(
                  "capacity_" + decision.reason().name().toLowerCase(java.util.Locale.ROOT));
              LOG.info(
                  "Worker {} capacity {} -> {} reason={}",
                  owner,
                  previous,
                  decision.limit(),
                  decision.reason());
            }
          },
          1,
          1,
          TimeUnit.SECONDS);
    }
    maintenance.scheduleWithFixedDelay(
        () -> {
          try {
            var decision = slots.decision();
            store.heartbeat(
                queue,
                owner,
                running.get(),
                minimum,
                decision.limit(),
                options.capacity,
                decision.reason().name());
            store.telemetry.lastBeat = System.currentTimeMillis();
          } catch (RedisException failure) {
            slots.congested(Reason.REDIS);
            LOG.warn("Heartbeat unavailable");
          }
        },
        0,
        5,
        TimeUnit.SECONDS);
  }

  private void poll() {
    long nextClaim = System.nanoTime();
    long backoff = 100;
    while (!stopping.get()) {
      boolean reserved = false;
      try {
        reserved = slots.tryAcquire(100, TimeUnit.MILLISECONDS);
        if (!reserved || stopping.get()) continue;
        // Both poll and claim enforce pause and rate atomically in Lua.
        long readStart = System.nanoTime();
        Delivery recovered = null;
        if (System.nanoTime() - nextClaim >= 0) {
          recovered = store.reclaim(queue, owner, options.lease);
          if (recovered == null)
            nextClaim =
                System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(Math.min(1000, options.lease / 2));
        }
        Delivery d = recovered == null ? store.read(queue, owner) : recovered;
        observeRedis(readStart);
        backoff = 100;
        if (d == null) {
          Thread.sleep(20);
          continue;
        }
        if (stopping.get()) continue;
        executor.execute(() -> dispatch(d));
        reserved = false;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      } catch (RejectedExecutionException e) {
        if (!stopping.get()) throw e;
      } catch (RedisException e) {
        if (stopping.get()) break;
        slots.congested(Reason.REDIS);
        LOG.warn("Worker read interrupted: {}", e.getClass().getSimpleName());
        try {
          Thread.sleep(backoff);
          backoff = Math.min(5000, backoff * 2);
          if (!stopping.get()) store.ensureGroup(queue);
        } catch (InterruptedException stop) {
          Thread.currentThread().interrupt();
          break;
        } catch (RedisException unavailable) {
          LOG.warn("Redis unavailable");
        }
      } finally {
        if (reserved) slots.release();
      }
    }
  }

  @Override
  public synchronized void close() {
    if (!stopping.compareAndSet(false, true)) return;
    if (poller != null && poller != Thread.currentThread()) poller.interrupt();
    executor.shutdown();
    try {
      if (!executor.awaitTermination(options.grace, TimeUnit.MILLISECONDS)) {
        forced = true;
        executor.shutdownNow();
      }
      // The caller's thread may continue after run(), including a try-with-resources close.
      if (poller != null && poller != Thread.currentThread())
        pollingStopped.await(3500, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      forced = true;
      executor.shutdownNow();
      deadlines.shutdownNow();
      renewals.shutdownNow();
      maintenance.shutdownNow();
      controller.shutdownNow();
    }
  }
}
