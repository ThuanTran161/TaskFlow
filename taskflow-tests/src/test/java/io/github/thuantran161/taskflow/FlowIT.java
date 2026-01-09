package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class FlowIT {
  static final GenericContainer<?> redis =
      new GenericContainer<>(DockerImageName.parse(System.getProperty("taskflow.redis.image")))
          .withExposedPorts(6379)
          .withCreateContainerCmdModifier(
              cmd ->
                  java.util.Objects.requireNonNull(cmd.getHostConfig())
                      .withPortBindings(
                          new com.github.dockerjava.api.model.PortBinding(
                              com.github.dockerjava.api.model.Ports.Binding.bindIp("127.0.0.1"),
                              new com.github.dockerjava.api.model.ExposedPort(6379))))
          .withCommand("sh", "-c", "while true; do redis-server --appendonly yes || exit 1; done");
  static RedisStore store;

  @BeforeAll
  static void setup() {
    redis.start();
    store = new RedisStore("redis://" + redis.getHost() + ":" + redis.getMappedPort(6379), "it");
  }

  @AfterAll
  static void stop() {
    if (store != null) store.close();
    redis.stop();
  }

  @Test
  void concurrentAdmissionCountsPendingAndScheduledButAcceptsDuplicates() throws Exception {
    String url = "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379);
    try (var limited = new RedisStore(url, "limited", false, "", "{}", 3);
        var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      limited.ensureGroup("bounded");
      var request = new Request("test", 1, "bounded", 2, "same", 0L);
      var id = limited.submit(request);
      var lease = limited.start(limited.read("bounded", "owner"), 10000, 10000);
      limited.submit(new Request("test", 2, "bounded", 2, null, 5000L));
      var admitted = new AtomicInteger();
      var tasks =
          java.util.stream.IntStream.range(0, 32)
              .mapToObj(
                  i ->
                      pool.submit(
                          () -> {
                            try {
                              limited.submit(new Request("test", i, "bounded", 2, null, 0L));
                              admitted.incrementAndGet();
                            } catch (QueueFull expected) {
                              /* Other producers lost the race for the last slot. */
                            }
                          }))
              .toList();
      for (var task : tasks) task.get();
      assertEquals(1, admitted.get());
      assertEquals(id, limited.submit(request));
      assertTrue(limited.finish(lease, "SUCCEEDED", "", 0));
      assertNotNull(limited.submit(new Request("test", 3, "bounded", 2, null, 0L)));
    }
  }

  @Test
  void overloadedDependencyDrainsThenRecoversWithoutDroppingJobs() throws Exception {
    var queue = "adaptive";
    var gate = new java.util.concurrent.CountDownLatch(1);
    var active = new AtomicInteger();
    var peak = new AtomicInteger();
    var registry =
        new TaskRegistry()
            .register(
                "send",
                Integer.class,
                (value, ctx) -> {
                  if (value == 0 && ctx.attempt() == 1) throw new DownstreamOverloaded();
                  peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                  try {
                    gate.await();
                  } finally {
                    active.decrementAndGet();
                  }
                });
    var request = new Request("send", 0, queue, 3, "overload-key", 0L);
    String id = store.submit(request).jobId();
    try (var worker =
        new Worker(
            store, registry, queue, new Worker.Options(4, true, 20000, 1000, 5000, true, 2))) {
      Thread.startVirtualThread(worker::run);
      try {
        waitFor(() -> worker.currentCapacity() == 2);
        assertEquals(State.RETRY_WAIT, store.status(id).status());
        assertEquals("downstream_overloaded", store.status(id).lastError());
        for (int i = 1; i <= 8; i++) store.submit(new Request("send", i, queue, 1, null, 0L));
        waitFor(() -> active.get() == 2);
        assertEquals(2, store.stats(queue).path("pending").asInt());
        waitFor(() -> store.promote(queue) == 1);
        waitFor(() -> active.get() == 4);
        assertEquals(4, worker.currentCapacity());
        assertEquals(4, peak.get());
        waitFor(
            () ->
                store.workers().stream()
                    .anyMatch(
                        w ->
                            queue.equals(w.get("queue"))
                                && "4".equals(w.get("capacity"))
                                && "2".equals(w.get("minCapacity"))
                                && "4".equals(w.get("maxCapacity"))
                                && "RECOVERY".equals(w.get("lastAdjustment"))));
      } finally {
        gate.countDown();
      }
      waitFor(() -> store.status(id).status() == State.SUCCEEDED);
      assertEquals(2, store.status(id).attempt());
      assertEquals(id, store.submit(request).jobId());
      waitFor(() -> store.stats(queue).path("pending").asInt() == 0);
      assertEquals(0, store.stats(queue).path("ready").asInt());
    }
  }

  @Test
  void keyedExpiredLastAttemptIsFinalizedOnceAndRetained() throws Exception {
    String q = "exhausted";
    var request = new Request("send", 0, q, 1, "lease-key", 0L);
    var id = store.submit(request).jobId();
    store.ensureGroup(q);
    var old = store.start(store.read(q, "owner"), 100, 1000);
    assertNotNull(old);
    var takeover = takeOver(q, "next", 150);
    assertNull(store.start(takeover, 1000, 1000));
    assertEquals(State.DEAD_LETTER, store.status(id).status());
    assertEquals(1, store.dead(q).size());
    assertEquals(1, store.history(id).size());
    assertFalse(store.finish(old, "SUCCEEDED", "", 0));
    assertEquals(id, store.submit(request).jobId());
    var key =
        redis.execInContainer("redis-cli", "HGET", "it:jobs:" + id, "dedupe").getStdout().strip();
    assertTrue(
        Long.parseLong(redis.execInContainer("redis-cli", "TTL", key).getStdout().strip()) > 0);
  }

  @Test
  void deadlinesAreIndependentOfBlockedRedisRenewals() throws Exception {
    var entered = new java.util.concurrent.CountDownLatch(3);
    var interrupts = new java.util.concurrent.CountDownLatch(3);
    var tasks =
        new TaskRegistry()
            .register(
                "slow",
                Integer.class,
                (v, c) -> {
                  entered.countDown();
                  try {
                    Thread.sleep(10000);
                  } catch (InterruptedException stop) {
                    interrupts.countDown();
                    throw stop;
                  }
                });
    String q = "isolated";
    for (int i = 0; i < 3; i++) store.submit(new Request("slow", i, q, 2, null, 0L));
    try (var worker =
        new Worker(store, tasks, q, new Worker.Options(3, true, 1100, 200, 1500, true, 1))) {
      Thread.startVirtualThread(worker::run);
      assertTrue(entered.await(4, java.util.concurrent.TimeUnit.SECONDS));
      assertEquals(
          0, redis.execInContainer("redis-cli", "CLIENT", "PAUSE", "2400", "ALL").getExitCode());
      assertTrue(interrupts.await(1700, java.util.concurrent.TimeUnit.MILLISECONDS));
      waitFor(() -> worker.currentCapacity() == 1);
    }
    assertTrue(store.healthy());
  }

  @Test
  void shutdownDrainsAnActiveHandlerBeforeClosingStore() throws Exception {
    var entered = new java.util.concurrent.CountDownLatch(1);
    var tasks =
        new TaskRegistry()
            .register(
                "slow",
                Integer.class,
                (v, c) -> {
                  entered.countDown();
                  Thread.sleep(250);
                });
    var id = store.submit(new Request("slow", 1, "drain", 2, null, 0L)).jobId();
    var worker = new Worker(store, tasks, "drain", new Worker.Options(1, false, 5000, 2000, 1500));
    var thread = Thread.startVirtualThread(worker::run);
    try {
      assertTrue(entered.await(4, java.util.concurrent.TimeUnit.SECONDS));
    } finally {
      worker.close();
    }
    thread.join(2000);
    assertFalse(thread.isAlive());
    assertEquals(State.SUCCEEDED, store.status(id).status());
  }

  @Test
  void tracesLinkSubmissionAndExecutionThroughRedis() {
    io.opentelemetry.api.GlobalOpenTelemetry.resetForTest();
    var exporter = io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter.create();
    var provider =
        io.opentelemetry.sdk.trace.SdkTracerProvider.builder()
            .addSpanProcessor(
                io.opentelemetry.sdk.trace.export.SimpleSpanProcessor.create(exporter))
            .build();
    var sdk =
        io.opentelemetry.sdk.OpenTelemetrySdk.builder()
            .setTracerProvider(provider)
            .buildAndRegisterGlobal();
    try {
      var id = store.submit(new Request("traced", 1, "traces", 1, null, 0L)).jobId();
      var registry = new TaskRegistry().register("traced", Integer.class, (n, c) -> {});
      try (var worker = new Worker(store, registry, "traces")) {
        worker.execute(store.start(store.read("traces", "owner"), 5000, 5000));
      }
      var all = exporter.getFinishedSpanItems();
      assertEquals(2, all.stream().filter(s -> s.getName().startsWith("taskflow.redis.")).count());
      assertTrue(all.stream().allMatch(s -> s.getTraceId().equals(all.getFirst().getTraceId())));
      var spans = all.stream().filter(s -> !s.getName().startsWith("taskflow.redis.")).toList();
      assertEquals(2, spans.size());
      assertEquals("taskflow.submit", spans.getFirst().getName());
      assertEquals("taskflow.execute", spans.getLast().getName());
      assertEquals(spans.getFirst().getSpanId(), spans.getLast().getParentSpanId());
      assertEquals(store.status(id).traceId(), spans.getLast().getTraceId());
    } finally {
      sdk.close();
      io.opentelemetry.api.GlobalOpenTelemetry.resetForTest();
    }
  }

  @Test
  void dedupeAndReconciliation() throws Exception {
    var r = new Request("send", "text", "emails", 3, "key", 0L);
    var ids = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
    try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      var futures =
          java.util.stream.IntStream.range(0, 100)
              .mapToObj(i -> pool.submit(() -> ids.add(store.submit(r).jobId())))
              .toList();
      for (var f : futures) f.get();
    }
    assertEquals(1, ids.size());
    assertThrows(
        Conflict.class,
        () -> store.submit(new Request("send", "different", "emails", 3, "key", 0L)));
    store.ensureGroup("emails");
    var d = store.read("emails", "A");
    assertNull(store.read("emails", "B"));
    var l = store.start(d, 5000, 5000);
    assertNull(store.start(d, 5000, 5000));
    var stale =
        new Lease(d, l.type(), l.payload(), new Context(d.jobId(), d.queue(), 1, "other", 0));
    assertFalse(store.finish(stale, "FAILED", "", 0));
    assertTrue(store.finish(l, "SUCCEEDED", "", 0));
    assertTrue(store.finish(l, "SUCCEEDED", "", 0));
    assertEquals(
        "0",
        redis
            .execInContainer("redis-cli", "XPENDING", "it:stream:emails", "taskflow")
            .getStdout()
            .strip());
  }

  @Test
  void concurrentPromotionRetryAndPoison() throws Exception {
    String q = "scheduled";
    var id = store.submit(new Request("bad", 1, q, 2, null, 300L)).jobId();
    store.ensureGroup(q);
    assertEquals(State.SCHEDULED, store.status(id).status());
    assertEquals(0, store.promote(q));
    waitFor(() -> !java.time.Instant.now().isBefore(store.status(id).scheduledAt()));
    try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      var a = pool.submit(() -> store.promote(q));
      var b = pool.submit(() -> store.promote(q));
      assertEquals(1, a.get() + b.get());
    }
    var first = store.start(store.read(q, "A"), 5000, 5000);
    assertTrue(store.finish(first, "RETRY", "failed", 1));
    assertEquals(State.RETRY_WAIT, store.status(id).status());
    waitFor(() -> store.promote(q) == 1);
    var second = store.start(store.read(q, "B"), 5000, 5000);
    assertFalse(store.finish(first, "SUCCEEDED", "", 0));
    assertEquals(2, second.context().attempt());
    assertTrue(store.finish(second, "RETRY", "failed", 1));
    assertEquals(State.DEAD_LETTER, store.status(id).status());
    assertEquals(1, store.dead(q).size());
    var invalid = store.submit(new Request("unknown", 1, q, 4, null, 0L));
    new Worker(store, new TaskRegistry(), q).execute(store.start(store.read(q, "C"), 5000, 5000));
    assertEquals(State.DEAD_LETTER, store.status(invalid.jobId()).status());
    assertEquals(2, store.dead(q).size());
    assertEquals(4000, new RetryPolicy(1000, 2, 5000, 0).delay(3, .5));
  }

  static void waitFor(java.util.function.BooleanSupplier condition) throws InterruptedException {
    long end = System.nanoTime() + java.time.Duration.ofSeconds(10).toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > end) fail("Condition timed out");
      Thread.sleep(10);
    }
  }

  @Test
  void boundIntakeDuringTimeout() throws Exception {
    var q = "slow";
    var calls = new AtomicInteger();
    var release = new java.util.concurrent.CountDownLatch(1);
    var interrupted = new AtomicInteger();
    var tasks =
        new TaskRegistry()
            .register(
                "block",
                Integer.class,
                (value, ctx) -> {
                  calls.incrementAndGet();
                  while (release.getCount() > 0) {
                    try {
                      release.await();
                    } catch (InterruptedException stop) {
                      interrupted.incrementAndGet();
                    }
                  }
                });
    for (int i = 0; i < 4; i++) store.submit(new Request("block", i, q, 2, null, null));
    var worker = new Worker(store, tasks, q, new Worker.Options(2, true, 250, 20, 500));
    var polling = Thread.startVirtualThread(worker::run);
    try {
      waitFor(() -> interrupted.get() == 2);
      assertEquals(2, calls.get());
      assertTrue(
          redis
              .execInContainer("redis-cli", "XPENDING", "it:stream:slow", "taskflow")
              .getStdout()
              .startsWith("2"));
    } finally {
      worker.close();
      release.countDown();
      polling.join(2000);
    }
    assertFalse(polling.isAlive());
    assertThrows(IllegalArgumentException.class, () -> new Worker.Options(0, true, 0, 0, 0));
  }

  @Test
  void fencesAndRestores() throws Exception {
    String q = "recover";
    store.ensureGroup(q);
    var id = store.submit(new Request("sample", "data", q, 2, null, null)).jobId();
    var first = store.start(store.read(q, "a"), 400, 5000);
    var premature = store.reclaim(q, "b", 0);
    assertNull(store.start(premature, 400, 5000));
    assertTrue(store.renew(first, 300));
    var next = takeOver(q, "b", 300);
    var replacement = store.start(next, 3000, 5000);
    assertEquals(2, replacement.context().attempt());
    assertFalse(store.renew(first, 500));
    for (String outcome : java.util.List.of("SUCCEEDED", "RETRY", "PERMANENT"))
      assertFalse(store.finish(first, outcome, "", 1));
    assertEquals(State.RUNNING, store.status(id).status());
    assertTrue(store.finish(replacement, "SUCCEEDED", "", 0));
    var last = store.submit(new Request("lost", 1, q, 1, null, null)).jobId();
    store.read(q, "crash-before-grant");
    var grant = store.start(store.reclaim(q, "new", 0), 100, 200);
    assertEquals(1, grant.context().attempt());
    assertNull(store.start(takeOver(q, "final", 110), 300, 300));
    assertEquals(State.DEAD_LETTER, store.status(last).status());
  }

  static Delivery takeOver(String queue, String worker, long idle) throws InterruptedException {
    var delivery = new java.util.concurrent.atomic.AtomicReference<Delivery>();
    waitFor(
        () -> {
          delivery.set(store.reclaim(queue, worker, idle));
          return delivery.get() != null;
        });
    return delivery.get();
  }

  @Test
  void legitimateLongWorkRenews() throws Exception {
    var q = "long";
    var release = new java.util.concurrent.CountDownLatch(1);
    var entered = new java.util.concurrent.CountDownLatch(1);
    var id = store.submit(new Request("run", 1, q, 3, null, null)).jobId();
    var worker =
        new Worker(
            store,
            new TaskRegistry()
                .register(
                    "run",
                    Integer.class,
                    (v, c) -> {
                      entered.countDown();
                      release.await();
                    }),
            q,
            new Worker.Options(1, false, 6000, 500, 450));
    var poller = Thread.startVirtualThread(worker::run);
    try {
      assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
      long start = System.nanoTime();
      waitFor(() -> System.nanoTime() - start > 1100000000L);
      assertNull(store.reclaim(q, "bad", 450));
      release.countDown();
      waitFor(() -> store.status(id).status() == State.SUCCEEDED);
      assertEquals(1, store.status(id).attempt());
    } finally {
      release.countDown();
      worker.close();
      poller.join(2000);
    }
  }

  @Test
  void telemetryAndRetention() throws Exception {
    var q = "monitored";
    store.ensureGroup(q);
    store.heartbeat(q, "active", 0);
    assertTrue(store.workers().stream().anyMatch(w -> "active".equals(w.get("workerId"))));
    var id = store.submit(new Request("run", "private", q, 1, "private", null)).jobId();
    assertEquals(1, store.stats(q).get("ready").asInt());
    var l = store.start(store.read(q, "active"), 5000, 5000);
    assertEquals(1, store.stats(q).get("pending").asInt());
    assertTrue(store.finish(l, "SUCCEEDED", "", 0));
    assertEquals(0, store.stats(q).get("pending").asInt());
    assertFalse(store.history(id).toString().contains("private"));
    assertEquals(1, store.history(id).size());
    long ttl =
        Long.parseLong(
            redis.execInContainer("redis-cli", "TTL", "it:jobs:" + id).getStdout().strip());
    assertTrue(ttl > 86000 && ttl <= 86400);
  }

  @Test
  void compareSinks() throws Exception {
    for (boolean unique : new boolean[] {false, true}) {
      java.util.Collection<String> sink =
          unique ? new java.util.HashSet<>() : new java.util.ArrayList<>();
      RecoveryFixture.check(
          store,
          String.class,
          () -> (report, context) -> sink.add(report),
          "report-42",
          "report-42",
          sink::size,
          unique ? 1 : 2,
          java.nio.file.Path.of("target/recovery/" + (unique ? "unique" : "append")));
    }
  }

  @Test
  void poisonAndWrongKeyTypes() throws Exception {
    String q = "poison";
    store.ensureGroup(q);
    redis.execInContainer("redis-cli", "XADD", "it:stream:poison", "*", "invalid", "envelope");
    assertNull(store.start(store.read(q, "reader"), 1000, 2000));
    assertEquals(1, store.dead(q).size());
    var id = store.submit(new Request("number", "broken", q, 5, null, null)).jobId();
    var registry =
        new TaskRegistry()
            .register("number", Integer.class, (i, c) -> fail("Must reject malformed data"));
    new Worker(store, registry, q).execute(store.start(store.read(q, "a"), 1000, 2000));
    assertEquals(State.DEAD_LETTER, store.status(id).status());
    redis.execInContainer("redis-cli", "SET", "it:delayed:wrong", "not-a-set");
    assertThrows(
        io.lettuce.core.RedisException.class,
        () -> store.submit(new Request("task", 1, "wrong", 1, null, 10L)));
    assertEquals(
        "0", redis.execInContainer("redis-cli", "EXISTS", "it:stream:wrong").getStdout().strip());
  }

  @Test
  void rejectedWriteAndCleanup() throws Exception {
    try {
      redis.execInContainer("redis-cli", "CONFIG", "SET", "maxmemory", "1");
      assertThrows(
          io.lettuce.core.RedisException.class,
          () -> store.submit(new Request("task", 1, "oom", 1, null, null)));
    } finally {
      redis.execInContainer("redis-cli", "CONFIG", "SET", "maxmemory", "0");
    }
    assertEquals(
        "0", redis.execInContainer("redis-cli", "EXISTS", "it:stream:oom").getStdout().strip());
    redis.execInContainer("redis-cli", "XADD", "it:dead:cleanup", "1-0", "reason", "old");
    var delayed = store.submit(new Request("task", 1, "cleanup", 2, null, 31536000000L));
    store.promote("cleanup");
    assertTrue(store.dead("cleanup").isEmpty());
    assertEquals(State.SCHEDULED, store.status(delayed.jobId()).status());
  }

  @Test
  void redisRestartsWithOutstandingDeliveries() throws Exception {
    String q = "restart";
    store.ensureGroup(q);
    var ids = new java.util.ArrayList<String>();
    for (int i = 0; i < 40; i++)
      ids.add(store.submit(new Request("task", i, q, 2, null, null)).jobId());
    store.read(q, "old");
    var shutdown = redis.execInContainer("redis-cli", "SHUTDOWN", "NOSAVE");
    assertEquals(0, shutdown.getExitCode());
    waitFor(
        () -> {
          try {
            return store.healthy();
          } catch (io.lettuce.core.RedisException unavailable) {
            return false;
          }
        });
    assertEquals(39, store.stats(q).get("ready").asInt());
    assertEquals(1, store.stats(q).get("pending").asInt());
    var lease = store.start(store.reclaim(q, "new", 0), 2000, 2000);
    assertTrue(store.finish(lease, "SUCCEEDED", "", 0));
    assertEquals(State.SUCCEEDED, store.status(ids.getFirst()).status());
  }

  @Test
  void pauseAndReplay() {
    var q = "pause";
    store.ensureGroup(q);
    var id = store.submit(new Request("task", 1, q, 2, null, null)).jobId();
    var delivery = store.read(q, "A");
    store.pause(q, true);
    assertTrue(store.paused(q));
    assertNull(store.start(delivery, 1000, 1000));
    assertEquals(0, store.status(id).attempt());
    store.pause(q, false);
    var grant = store.start(delivery, 1000, 1000);
    assertTrue(store.finish(grant, "PERMANENT", "invalid_task", 0));
    var newId = store.replay(id, "replay").jobId();
    assertEquals(newId, store.replay(id, "replay").jobId());
    assertNotEquals(id, newId);
    assertEquals(id, store.status(newId).originalJobId());
    assertEquals(0, store.status(newId).attempt());
    assertEquals(State.DEAD_LETTER, store.status(id).status());
  }

  @Test
  void directClientSharesScopeAndValidation() {
    try (var sdk =
        new io.github.thuantran161.taskflow.sdk.TaskFlowClient(
            "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379), "it")) {
      var a = new Request("task", java.util.Map.of("b", 1, "a", 2), "shared", 2, "client", 0L);
      var b = new Request("task", java.util.Map.of("a", 2, "b", 1), "shared", 2, "client", 0L);
      var id = sdk.submit(a).jobId();
      assertEquals(id, store.submit(b).jobId());
      assertEquals(State.QUEUED, sdk.status(id).status());
      assertThrows(
          IllegalArgumentException.class, () -> sdk.submit(new Request("big", "a".repeat(65536))));
    }
  }

  @Test
  void priorityAndRateAcrossConsumers() throws Exception {
    String q = "fair";
    store.ensureGroup(q);
    for (Priority lane : Priority.values()) {
      for (int i = 0; i < 12; i++) store.submit(new Request("task", i, q, 1, null, null, lane));
    }
    var counts = new java.util.EnumMap<Priority, Integer>(Priority.class);
    for (int i = 0; i < 10; i++) {
      var delivery = store.read(q, "c" + i);
      int seq = counts.merge(delivery.priority(), 1, Integer::sum);
      var lease = store.start(delivery, 5000, 5000);
      assertEquals("" + (seq - 1), lease.payload());
      assertTrue(store.finish(lease, "SUCCEEDED", "", 0));
    }
    assertEquals(java.util.Map.of(Priority.HIGH, 6, Priority.NORMAL, 3, Priority.LOW, 1), counts);
    store.rateLimit(q, 2);
    assertNotNull(store.read(q, "new1"));
    assertNotNull(store.read(q, "new2"));
    assertNull(store.read(q, "new3"));
    assertEquals(2, store.stats(q).get("pending").asInt());
    waitFor(() -> store.read(q, "new3") != null);
    store.rateLimit(q, 0);
    assertNotNull(store.read(q, "new4"));
  }

  @Test
  void regionalFailoverAndDeadlines() throws Exception {
    String uri = "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379);
    try (var a = new RedisStore(uri, "geo", false, "east", "{\"task\":350}");
        var b = new RedisStore(uri, "geo", false, "west", "{}")) {
      assertFalse(a.healthy());
      assertEquals("east:1", a.activate("none"));
      assertTrue(a.healthy());
      assertFalse(b.healthy());
      assertThrows(io.lettuce.core.RedisException.class, () -> b.submit(new Request("task", 2)));
      a.ensureGroup("default");
      var id = a.submit(new Request("task", 1)).jobId();
      var l = a.start(a.read("default", "old"), 200, 30000);
      assertEquals(350, l.context().timeoutMs());
      assertEquals("west:2", b.activate("east:1"));
      assertThrows(io.lettuce.core.RedisException.class, () -> a.activate("east:1"));
      assertFalse(a.finish(l, "SUCCEEDED", "", 0));
      assertFalse(a.renew(l, 1000));
      assertEquals("east:3", a.activate("west:2"));
      assertFalse(a.finish(l, "SUCCEEDED", "", 0));
      assertEquals("west:4", b.activate("east:3"));
      var recovered = new java.util.concurrent.atomic.AtomicReference<Delivery>();
      waitFor(
          () -> {
            recovered.set(b.reclaim("default", "new", 250));
            return recovered.get() != null;
          });
      var replacement = b.start(recovered.get(), 3000, 6000);
      assertEquals(l.context().effectKey(), replacement.context().effectKey());
      b.finish(replacement, "PERMANENT", "invalid_task", 0);
      var replay = b.replay(id, "retry");
      assertEquals(id, b.status(replay.jobId()).effectKey());
    }
  }

  @Test
  void cronRacesAndRestarts() throws Exception {
    String queue = "cron";
    var req = new Request("task", 1, queue, 2, null, 0L);
    long now = store.clock();
    assertTrue(store.fire(req, "daily", -1, now + 60000).isEmpty());
    try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      var a = pool.submit(() -> store.fire(req, "daily", -1, now));
      var b = pool.submit(() -> store.fire(req, "daily", -1, now));
      assertNotEquals(a.get().isPresent(), b.get().isPresent());
    }
    assertEquals(1, store.stats(queue).get("ready").asInt());
    assertEquals(now, store.lastRun(queue, "daily"));
    assertTrue(store.fire(req, "daily", -1, now).isEmpty());
    var rule =
        new io.github.thuantran161.taskflow.scheduler.CronSchedule.Definition(
            "each", "* * * * * *", "Asia/Ho_Chi_Minh", req);
    var scheduler =
        new io.github.thuantran161.taskflow.scheduler.CronSchedule(queue, java.util.List.of(rule));
    scheduler.tick(store);
    assertTrue(store.lastRun(queue, "each") > 0);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new io.github.thuantran161.taskflow.scheduler.CronSchedule(
                queue, java.util.List.of(rule, rule)));
  }

  @Test
  void immediate() {
    var registry = new TaskRegistry();
    var count = new AtomicInteger();
    var id = store.submit(new Request("example", "input")).jobId();
    assertEquals(State.QUEUED, store.status(id).status());
    registry.register(
        "example",
        String.class,
        (data, ctx) -> {
          assertEquals("input", data);
          assertEquals(State.RUNNING, store.status(id).status());
          count.incrementAndGet();
        });
    var worker = new Worker(store, registry, "default");
    var delivery = store.read("default", "worker1");
    worker.execute(store.start(delivery, 5000, 5000));
    assertEquals(1, count.get());
    assertEquals(State.SUCCEEDED, store.status(id).status());
    assertNull(store.read("default", "worker2"));
    assertThrows(
        IllegalArgumentException.class,
        () -> registry.register("example", String.class, (d, c) -> count.incrementAndGet()));
    assertThrows(IllegalArgumentException.class, () -> new Request("bad type", 1));
  }
}
