package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import com.github.dockerjava.api.model.*;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;
import java.nio.file.*;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

final class InventoryIT {
  private static final String PG =
      "postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325";
  private static final String QUEUE = "inventory";

  private static GenericContainer<?> service(String image, int port) {
    return new GenericContainer<>(image)
        .withExposedPorts(port)
        .withCreateContainerCmdModifier(
            cmd ->
                Objects.requireNonNull(cmd.getHostConfig())
                    .withPortBindings(
                        new PortBinding(Ports.Binding.bindIp("127.0.0.1"), new ExposedPort(port))));
  }

  @Test
  void reservationsSurviveRedeliveryAndConcurrentWriters() throws Exception {
    String password = UUID.randomUUID().toString();
    try (var pg =
            service(PG, 5432)
                .withEnv("POSTGRES_PASSWORD", password)
                .waitingFor(
                    Wait.forLogMessage(
                        ".*database system is ready to accept connections.*\\n", 2));
        var redis =
            service(System.getProperty("taskflow.redis.image"), 6379)
                .withCommand(
                    "redis-server", "--appendonly", "yes", "--maxmemory-policy", "noeviction")) {
      pg.start();
      redis.start();
      var config = new HikariConfig();
      config.setJdbcUrl(
          "jdbc:postgresql://127.0.0.1:" + pg.getMappedPort(5432) + "/postgres?socketTimeout=10");
      config.setUsername("postgres");
      config.setPassword(password);
      config.setMaximumPoolSize(8);
      config.setConnectionTimeout(5000);
      try (var pool = new HikariDataSource(config);
          var store =
              new RedisStore("redis://127.0.0.1:" + redis.getMappedPort(6379), "inventory")) {
        try (var db = pool.getConnection();
            var sql = db.createStatement()) {
          sql.execute(
              Files.readString(
                  Path.of(System.getProperty("basedir"), "..", "scripts", "receipts.sql")));
          sql.execute("CREATE TABLE stock (sku int PRIMARY KEY, units int CHECK (units >= 0))");
          sql.execute("INSERT INTO stock VALUES (1,1000000)");
          sql.execute("CREATE TABLE reservations (order_id int PRIMARY KEY)");
        }
        assertThrows(
            SQLException.class,
            () ->
                JdbcEffects.once(
                    pool,
                    "reserve",
                    "rollback",
                    tx -> {
                      try (var sql = tx.createStatement()) {
                        sql.executeUpdate("UPDATE stock SET units=units-1");
                        throw new SQLException("simulated failure");
                      }
                    }));
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
          var results = new ArrayList<Future<JdbcEffects.Outcome>>();
          for (int i = 0; i < 32; i++) results.add(threads.submit(() -> reserve(pool, -1)));
          int writes = 0;
          for (var result : results)
            if (result.get(15, TimeUnit.SECONDS) == JdbcEffects.Outcome.APPLIED) writes++;
          assertEquals(1, writes);
        }
        // A worker commits PostgreSQL, then disappears before writing the Redis ACK.
        store.ensureGroup(QUEUE);
        var lost = store.submit(request(0));
        var lease = store.start(store.read(QUEUE, "lost"), 300, 10000);
        assertEquals(JdbcEffects.Outcome.APPLIED, reserve(pool, 0));
        exercise(store, pool, lost);
        assertFalse(store.finish(lease, "SUCCEEDED", "", 0));
      }
    }
  }

  private static Request request(int id) {
    return new Request("reserve", id, QUEUE, 3, "reserve-" + id, 0L);
  }

  private static JdbcEffects.Outcome reserve(DataSource pool, int order) throws SQLException {
    // The business key also covers resubmissions after Redis retention expires.
    return JdbcEffects.once(
        pool,
        "reserve",
        Integer.toString(order),
        tx -> {
          try (var decrement =
                  tx.prepareStatement("UPDATE stock SET units=units-1 WHERE sku=1 AND units>0");
              var receipt = tx.prepareStatement("INSERT INTO reservations VALUES (?)")) {
            if (decrement.executeUpdate() != 1) throw new SQLException("stock exhausted");
            receipt.setInt(1, order);
            receipt.executeUpdate();
          }
        });
  }

  private static void exercise(RedisStore store, DataSource pool, Submission lost)
      throws Exception {
    int seconds = Integer.getInteger("inventory.seconds", 3);
    assertTrue(seconds > 0 && seconds <= 14400);
    var duplicates = new AtomicInteger();
    var registry =
        new TaskRegistry()
            .register(
                "reserve",
                Integer.class,
                (order, context) -> {
                  if (reserve(pool, order) == JdbcEffects.Outcome.ALREADY_APPLIED)
                    duplicates.incrementAndGet();
                });
    var options = new Worker.Options(4, true, 15000, 5000, 1000, true, 1);
    try (var a = new Worker(store, registry, QUEUE, options);
        var b = new Worker(store, registry, QUEUE, options)) {
      Thread.startVirtualThread(a::run);
      Thread.startVirtualThread(b::run);
      var ids = new ArrayList<Submission>();
      long start = System.nanoTime();
      long end = start + Duration.ofSeconds(seconds).toNanos();
      // Two independently admitted jobs per order, even if producer deduplication is bypassed.
      for (int order = 1; System.nanoTime() < end; order++) {
        long tick = System.nanoTime();
        var first = store.submit(request(order));
        assertEquals(first, store.submit(request(order)));
        ids.add(first);
        ids.add(store.submit(new Request("reserve", order, QUEUE, 3, null, 0L)));
        if (order % 1000 == 0) System.out.println("Inventory orders submitted " + order);
        TimeUnit.NANOSECONDS.sleep(Math.max(0, tick + 20000000L - System.nanoTime()));
      }
      long stop = System.nanoTime();
      long deadline = stop + TimeUnit.SECONDS.toNanos(60);
      while (true) {
        var stats = store.stats(QUEUE);
        if (stats.get("ready").asInt() + stats.get("pending").asInt() + stats.get("retry").asInt()
            == 0) break;
        assertTrue(System.nanoTime() < deadline, "Queue did not drain");
        store.promote(QUEUE);
        Thread.sleep(50);
      }
      assertEquals(State.SUCCEEDED, store.status(lost.jobId()).status());
      assertEquals(2, store.status(lost.jobId()).attempt());
      int orders = ids.size() / 2;
      assertEquals(orders + 1, duplicates.get());
      assertEquals(ids.size(), new HashSet<>(ids).size());
      long[] latency = new long[ids.size()];
      for (int i = 0; i < latency.length; i++) {
        var job = store.status(ids.get(i).jobId());
        assertEquals(State.SUCCEEDED, job.status());
        assertEquals(1, job.attempt());
        latency[i] = Duration.between(job.createdAt(), job.completedAt()).toMillis();
      }
      Arrays.sort(latency);
      try (var db = pool.getConnection();
          var sql = db.createStatement();
          var rows =
              sql.executeQuery(
                  "SELECT units, (SELECT count(*) FROM reservations), "
                      + "(SELECT count(*) FROM taskflow_receipts) FROM stock")) {
        assertTrue(rows.next());
        assertEquals(1000000 - orders - 2, rows.getInt(1));
        assertEquals(orders + 2, rows.getInt(2));
        assertEquals(orders + 2, rows.getInt(3));
      }
      System.out.printf(
          Locale.ROOT,
          "INVENTORY seconds=%.2f orders=%d jobs=%d duplicates=%d p95_ms=%d p99_ms=%d max_ms=%d%n",
          (stop - start) / 1e9,
          orders,
          ids.size(),
          duplicates.get(),
          latency[(int) Math.ceil(.95 * latency.length) - 1],
          latency[(int) Math.ceil(.99 * latency.length) - 1],
          latency[latency.length - 1]);
    }
  }
}
