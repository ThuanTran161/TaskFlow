package io.github.thuantran161.taskflow.worker;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.lettuce.core.RedisException;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Worker implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  public record Options(int capacity, boolean virtual, long timeout, long grace, long lease) {
    public Options {
      if (capacity < 1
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
  private final Semaphore slots;
  private final ExecutorService executor;
  private final ScheduledThreadPoolExecutor timer =
      new ScheduledThreadPoolExecutor(2, Thread.ofPlatform().daemon().factory());
  private final AtomicBoolean stopping = new AtomicBoolean();
  private volatile boolean forced;
  private volatile Thread poller;

  public Worker(RedisStore store, TaskRegistry tasks, String queue) {
    this(store, tasks, queue, Options.configured());
  }

  public Worker(RedisStore store, TaskRegistry tasks, String queue, Options options) {
    this.store = store;
    this.tasks = tasks;
    this.queue = Jobs.name(queue);
    this.options = options;
    slots = new Semaphore(options.capacity);
    executor =
        options.virtual
            ? Executors.newVirtualThreadPerTaskExecutor()
            : Executors.newFixedThreadPool(
                options.capacity, Thread.ofPlatform().daemon().factory());
    timer.setRemoveOnCancelPolicy(true);
    store.ensureGroup(queue);
  }

  public void execute(Lease lease) {
    String outcome = "SUCCEEDED", error = "";
    long delay = 0;
    try {
      tasks.invoke(lease, RedisStore.JSON::readValue);
    } catch (InterruptedException stop) {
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
      error = "handler_failure";
      delay = retry.delay(lease.context().attempt(), Math.random());
    }
    if (!forced && !Thread.currentThread().isInterrupted())
      store.finish(lease, outcome, error, delay);
  }

  private void dispatch(Delivery delivery) {
    try {
      if (forced) return;
      var l = store.start(delivery, options.lease, options.timeout);
      if (l == null) return;
      var thread = Thread.currentThread();
      var live = new AtomicBoolean(true);
      var deadline =
          timer.schedule(
              () -> {
                synchronized (live) {
                  if (live.get()) {
                    store.telemetry.count("execution_timeouts");
                    thread.interrupt();
                  }
                }
              },
              l.context().timeoutMs(),
              TimeUnit.MILLISECONDS);
      long period = options.lease / 3;
      var renewal =
          timer.scheduleWithFixedDelay(
              () -> {
                if (forced || !live.get()) return;
                try {
                  if (!store.renew(l, options.lease)) {
                    synchronized (live) {
                      if (live.get()) thread.interrupt();
                    }
                  }
                } catch (RedisException unavailable) {
                  LOG.warn("Lease renewal unavailable for {}", l.context().jobId());
                }
              },
              period,
              period,
              TimeUnit.MILLISECONDS);
      long start = System.nanoTime();
      store.telemetry.active.incrementAndGet();
      try {
        execute(l);
      } finally {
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
      poller = Thread.currentThread();
    }
    timer.scheduleWithFixedDelay(
        () -> {
          try {
            store.heartbeat(queue, owner, store.telemetry.active.get());
            store.telemetry.lastBeat = System.currentTimeMillis();
          } catch (RedisException failure) {
            LOG.warn("Heartbeat unavailable");
          }
        },
        0,
        5,
        TimeUnit.SECONDS);
    long nextClaim = System.nanoTime();
    long backoff = 100;
    while (!stopping.get()) {
      boolean reserved = false;
      try {
        reserved = slots.tryAcquire(100, TimeUnit.MILLISECONDS);
        if (!reserved || stopping.get()) continue;
        if (store.paused(queue)) {
          Thread.sleep(100);
          continue;
        }
        Delivery recovered = null;
        if (System.nanoTime() - nextClaim >= 0) {
          recovered = store.reclaim(queue, owner, options.lease);
          if (recovered == null)
            nextClaim =
                System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(Math.min(1000, options.lease / 2));
        }
        Delivery d = recovered == null ? store.read(queue, owner) : recovered;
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
    executor.shutdown();
    try {
      if (!executor.awaitTermination(options.grace, TimeUnit.MILLISECONDS)) {
        forced = true;
        executor.shutdownNow();
      }
      if (poller != null && poller != Thread.currentThread()) poller.join(3500);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      forced = true;
      executor.shutdownNow();
      timer.shutdownNow();
    }
  }
}
