package io.github.thuantran161.taskflow.scheduler;

import io.github.thuantran161.taskflow.core.Jobs;
import io.github.thuantran161.taskflow.redis.RedisStore;

public final class Scheduler {
  private Scheduler() {}

  public static void main(String[] args) throws InterruptedException {
    var queue = Jobs.name(System.getenv().getOrDefault("TASKFLOW_QUEUE", "default"));
    var calendar = CronSchedule.load(System.getenv("TASKFLOW_CRON_FILE"), queue);
    try (var store = RedisStore.open()) {
      store.telemetry.serve(store, queue);
      long wait = 100;
      while (!Thread.currentThread().isInterrupted()) {
        try {
          calendar.tick(store);
          int moved = store.promote(queue);
          wait = 100;
          if (moved < 64) Thread.sleep(100);
        } catch (io.lettuce.core.RedisException e) {
          System.err.println("Promotion unavailable: " + e.getClass().getSimpleName());
          Thread.sleep(wait);
          wait = Math.min(5000, wait * 2);
        }
      }
    }
  }
}
