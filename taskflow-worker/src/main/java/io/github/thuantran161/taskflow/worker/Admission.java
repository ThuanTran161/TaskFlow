package io.github.thuantran161.taskflow.worker;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

/** Reduce permits without cancelling in-flight jobs. Negative permits represent drain debt. */
final class Admission extends Semaphore {
  private static final long serialVersionUID = 1L;
  private final int ceiling;
  private final AtomicBoolean pressure = new AtomicBoolean();
  private volatile int limit;

  Admission(int capacity) {
    super(capacity);
    limit = ceiling = capacity;
  }

  int limit() {
    return limit;
  }

  void congested() {
    pressure.set(true);
  }

  synchronized void sample(double load, int active) {
    boolean overloaded = pressure.getAndSet(false) || load >= 0.9;
    int target = limit;
    if (overloaded) target = Math.max(1, limit / 2);
    else if (load >= 0 && load < 0.75 && active >= limit) target = Math.min(ceiling, limit + 1);
    if (target < limit) reducePermits(limit - target);
    if (target > limit) release(target - limit);
    limit = target;
  }
}
