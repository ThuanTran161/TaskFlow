package io.github.thuantran161.taskflow.scheduler;

import io.github.thuantran161.taskflow.core.Jobs;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.springframework.scheduling.support.CronExpression;

public final class CronSchedule {
  public record Definition(String name, String expression, String zone, Jobs.Request job) {}

  private record Rule(String name, CronExpression expression, ZoneId zone, Jobs.Request job) {}

  private final List<Rule> rules;

  public CronSchedule(String queue, List<Definition> config) {
    if (config.size() > 100) throw new IllegalArgumentException("Too many cron definitions");
    Set<String> seen = new HashSet<>();
    rules =
        config.stream()
            .map(
                d -> {
                  if (!seen.add(Jobs.name(d.name))
                      || !d.job.queue().equals(queue)
                      || d.job.idempotencyKey() != null
                      || d.job.delayMs() != 0)
                    throw new IllegalArgumentException(
                        "Repeated name, wrong queue or incompatible request");
                  return new Rule(
                      d.name, CronExpression.parse(d.expression), ZoneId.of(d.zone), d.job);
                })
            .toList();
  }

  public static CronSchedule load(String file, String queue) {
    if (file == null || file.isBlank()) return new CronSchedule(queue, List.of());
    try {
      return new CronSchedule(
          queue, List.of(RedisStore.JSON.readValue(Path.of(file).toFile(), Definition[].class)));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public void tick(RedisStore store) {
    if (rules.isEmpty()) return;
    long now = store.clock();
    if (now / 1000 == lastTick) return;
    for (Rule rule : rules) {
      long previous = store.lastRun(rule.job.queue(), rule.name);
      long base = previous < 0 ? now - now % 1000 - 1 : Math.max(previous, now - 60000);
      // Only the latest missed occurrence is eligible. No backfill before first registration.
      var next = rule.expression.next(Instant.ofEpochMilli(base).atZone(rule.zone));
      long due = -1;
      while (next != null && next.toInstant().toEpochMilli() <= now) {
        due = next.toInstant().toEpochMilli();
        next = rule.expression.next(next);
      }
      if (due >= 0) {
        try {
          store.fire(rule.job, rule.name, previous, due);
        } catch (io.github.thuantran161.taskflow.core.Jobs.QueueFull full) {
          // Leave the occurrence uncommitted. Promotion must still run to drain this queue.
          return;
        }
      }
    }
    lastTick = now / 1000;
  }

  private long lastTick = -1;
}
