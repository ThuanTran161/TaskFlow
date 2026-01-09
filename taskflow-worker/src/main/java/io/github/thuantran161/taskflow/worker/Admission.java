package io.github.thuantran161.taskflow.worker;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Reduce permits without cancelling in-flight jobs. Negative permits represent drain debt. */
final class Admission extends Semaphore {
  private static final long serialVersionUID = 1L;

  enum Reason {
    FIXED,
    INITIAL,
    REDIS,
    TIMEOUT,
    DOWNSTREAM,
    CPU,
    RECOVERY
  }

  record Decision(int limit, Reason reason) implements java.io.Serializable {}

  private final int floor;
  private final int ceiling;
  private final AtomicReference<Reason> pressure = new AtomicReference<>();
  private final AtomicInteger peak = new AtomicInteger();
  private volatile Decision decision;
  private int hotWindows;
  private int healthyWindows;

  Admission(int floor, int ceiling) {
    super(ceiling);
    if (floor < 1 || floor > ceiling)
      throw new IllegalArgumentException("Invalid admission bounds");
    this.floor = floor;
    this.ceiling = ceiling;
    decision = new Decision(ceiling, floor == ceiling ? Reason.FIXED : Reason.INITIAL);
  }

  Decision decision() {
    return decision;
  }

  void running(int count) {
    if (count > peak.get()) peak.accumulateAndGet(count, Math::max);
  }

  void congested(Reason reason) {
    pressure.compareAndSet(null, reason);
  }

  // Only the controller thread resizes. Polling and execution never wait for a sample.
  void sample(double load, int active) {
    if (floor == ceiling) return;
    int limit = decision.limit();
    boolean saturated = Math.max(active, peak.getAndSet(0)) >= limit;
    Reason reason = pressure.getAndSet(null);
    boolean measured = load >= 0 && load <= 1;
    hotWindows = (measured && load >= .90 && saturated) ? hotWindows + 1 : 0;
    if (reason == null && hotWindows >= 2) reason = Reason.CPU;
    if (reason != null) {
      hotWindows = healthyWindows = 0;
      int target = Math.max(floor, limit / 2);
      if (target < limit) {
        reducePermits(limit - target);
        decision = new Decision(target, reason);
      }
      return;
    }
    // Unsupported JVM CPU sampling must not permanently trap the worker at its floor.
    if (measured && load >= .75) {
      healthyWindows = 0;
      return;
    }
    healthyWindows = Math.min(2, healthyWindows + 1);
    if (limit < ceiling
        && saturated
        && active <= limit
        && healthyWindows >= 2
        && availablePermits() >= 0) {
      int target = Math.min(ceiling, limit + Math.max(1, limit / 4));
      decision = new Decision(target, Reason.RECOVERY);
      release(target - limit);
    }
  }
}
