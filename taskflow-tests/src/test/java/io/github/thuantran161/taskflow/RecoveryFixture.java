package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;

/** Test-only redelivery checkpoint. The supplied probe counts committed effects. */
public final class RecoveryFixture {
  private RecoveryFixture() {}

  public static <T> void check(
      RedisStore redis,
      Class<T> type,
      Supplier<TaskRegistry.Handler<T>> factory,
      T input,
      String businessKey,
      IntSupplier probe,
      int expected,
      Path output)
      throws Exception {
    var q = Jobs.id();
    long seed = 42;
    var timeline = new ArrayList<String>();
    var errors = new ArrayList<String>();
    var result = new LinkedHashMap<String, Object>();
    result.put("seed", seed);
    result.put("jdk", Runtime.version().toString());
    result.put("redis", System.getProperty("taskflow.redis.image"));
    result.put("leaseMs", 250);
    result.put("timeline", timeline);
    result.put("violations", errors);
    long start = System.nanoTime();
    try {
      redis.ensureGroup(q);
      var id = redis.submit(new Request("probe", input, q, 2, businessKey, null)).jobId();
      var a = redis.start(redis.read(q, "a"), 250, 3000);
      var registry = new TaskRegistry().register("probe", type, factory.get());
      registry.invoke(a, RedisStore.JSON::readValue);
      timeline.add("A wrote result under grant " + a.context().version());
      // Hold completion at this checkpoint until the replacement owns the entry.
      Delivery abandoned;
      while ((abandoned = redis.reclaim(q, "b", 260)) == null) {
        if (System.nanoTime() - start > 10000000000L) throw new TimeoutException();
        Thread.sleep(10);
      }
      var b = redis.start(abandoned, 5000, 5000);
      timeline.add("B acquired grant " + b.context().version());
      boolean stale = redis.finish(a, "SUCCEEDED", "", 0);
      if (stale) errors.add("Accepted stale completion");
      timeline.add("A completion accepted = " + stale);
      new TaskRegistry()
          .register("probe", type, factory.get())
          .invoke(b, RedisStore.JSON::readValue);
      boolean completed = redis.finish(b, "SUCCEEDED", "", 0);
      int effects = probe.getAsInt();
      long pending = redis.stats(q).get("pending").asLong();
      timeline.add(
          "B completed = " + completed + ", effects = " + effects + ", pending = " + pending);
      result.put("effects", effects);
      result.put("duplicates", Math.max(0, effects - 1));
      result.put("pending", pending);
      result.put("recoveryMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
      var status = redis.status(id);
      if (status.attempt() != 2 || status.status() != State.SUCCEEDED || pending != 0 || !completed)
        errors.add("Invalid outcome");
      if (effects != expected) errors.add("Unexpected effect count");
      assertTrue(errors.isEmpty(), errors.toString());
    } catch (Exception | AssertionError e) {
      errors.add(e.getClass().getSimpleName());
      throw e;
    } finally {
      Files.createDirectories(output.getParent());
      Files.writeString(
          Path.of(output + ".json"),
          RedisStore.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
      Files.writeString(
          Path.of(output + ".md"),
          "# Recovery checkpoints\n\n- "
              + String.join("\n- ", timeline)
              + "\n\nViolations: "
              + errors
              + "\n");
    }
  }
}
