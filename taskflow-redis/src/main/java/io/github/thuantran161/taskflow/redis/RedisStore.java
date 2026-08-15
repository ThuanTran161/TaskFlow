package io.github.thuantran161.taskflow.redis;

import static io.lettuce.core.XReadArgs.StreamOffset;

import com.fasterxml.jackson.databind.*;
import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.lettuce.core.*;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

public final class RedisStore implements Client, ExecutionStore, AutoCloseable {
  public static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
  private static final String LUA = resource("/lua/jobs.lua");
  private final RedisClient client;
  private final String scriptDigest;
  private final StatefulRedisConnection<String, String> connection, reader;
  private final RedisCommands<String, String> db;
  private final String prefix;
  private final String dlq = System.getenv().getOrDefault("TASKFLOW_DLQ", "true");
  private final String successTtl = ttl("SUCCESS", 86400000L);
  private final String failureTtl = ttl("FAILURE", 604800000L);
  private final String dedupeTtl = ttl("DEDUPE", 86400000L);

  private static String ttl(String kind, long defaultValue) {
    long value =
        Long.parseLong(
            System.getenv().getOrDefault("TASKFLOW_" + kind + "_TTL_MS", "" + defaultValue));
    if (value < 1000 || value > 31536000000L)
      throw new IllegalArgumentException("Invalid retention");
    return "" + value;
  }

  public final Telemetry telemetry = new Telemetry();

  public static RedisStore open() {
    return new RedisStore(
        System.getenv().getOrDefault("TASKFLOW_REDIS_URI", "redis://127.0.0.1:6379"),
        System.getenv().getOrDefault("TASKFLOW_NAMESPACE", "taskflow"));
  }

  public RedisStore(String uri, String namespace) {
    prefix = Jobs.name(namespace) + ":";
    if (!Set.of("true", "false").contains(dlq))
      throw new IllegalArgumentException("TASKFLOW_DLQ must be true or false");
    var address = RedisURI.create(uri);
    address.setTimeout(Duration.ofSeconds(3));
    client = RedisClient.create(address);
    client.setOptions(
        ClientOptions.builder()
            .requestQueueSize(1024)
            .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
            .build());
    try {
      connection = client.connect();
      reader = client.connect();
      db = connection.sync();
      scriptDigest = db.digest(LUA);
    } catch (RuntimeException e) {
      client.shutdown();
      throw e;
    }
  }

  private static String resource(String name) {
    try (var in = RedisStore.class.getResourceAsStream(name)) {
      return new String(Objects.requireNonNull(in).readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private String run(String... args) {
    try {
      return db.evalsha(scriptDigest, ScriptOutputType.VALUE, new String[0], args);
    } catch (RedisNoScriptException coldCache) {
      // NOSCRIPT proves no execution occurred. Never retry an ambiguous write here.
      return db.eval(LUA, ScriptOutputType.VALUE, new String[0], args);
    }
  }

  public static String encode(Object data) {
    try {
      return JSON.writeValueAsString(data);
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON", e);
    }
  }

  public Submission submit(Request r) {
    return submit(r, "");
  }

  private Submission submit(Request r, String original) {
    String payload = encode(JSON.convertValue(r.payload(), Object.class));
    if (payload.getBytes(StandardCharsets.UTF_8).length > 65536)
      throw new IllegalArgumentException("Oversize payload");

    String scope =
        Jobs.name(System.getenv().getOrDefault("TASKFLOW_APPLICATION", "default"))
            + ":"
            + r.queue()
            + ":"
            + r.taskType();
    String dedupe =
        r.idempotencyKey() == null
            ? ""
            : prefix + "dedupe:" + hash(scope + ":" + original + ":" + r.idempotencyKey());
    String fingerprint = hash(encode(List.of(payload, r.delayMs(), r.maxAttempts())));
    String id = Jobs.id();
    String result =
        run(
            prefix,
            "submit",
            r.queue(),
            id,
            r.taskType(),
            payload,
            r.maxAttempts().toString(),
            Jobs.id(),
            dedupe,
            fingerprint,
            "" + r.delayMs(),
            original);
    if ("CONFLICT".equals(result)) throw new Conflict();
    if (id.equals(result)) telemetry.count("jobs_submitted");
    return new Submission(result);
  }

  private static String hash(String s) {
    try {
      return HexFormat.of()
          .formatHex(
              java.security.MessageDigest.getInstance("SHA-256")
                  .digest(s.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Instant time(String ms) {
    return ms == null ? null : Instant.ofEpochMilli(Long.parseLong(ms));
  }

  public Status status(String id) {
    var h = db.hgetall(prefix + "jobs:" + Jobs.name(id));
    if (h.isEmpty()) throw new NoSuchElementException();
    return new Status(
        id,
        h.get("taskType"),
        h.get("queue"),
        State.valueOf(h.get("status")),
        Integer.parseInt(h.get("attempt")),
        Integer.parseInt(h.get("maxAttempts")),
        time(h.get("createdAt")),
        time(h.get("scheduledAt")),
        time(h.get("startedAt")),
        time(h.get("completedAt")),
        h.get("lastError"),
        h.get("traceId"),
        h.get("originalJobId"));
  }

  public Submission replay(String source, String key) {
    if (key == null || key.isBlank()) throw new IllegalArgumentException("Replay key required");
    var old = status(source);
    if (old.status() != State.DEAD_LETTER)
      throw new IllegalArgumentException("Only retained dead letters can be replayed");
    String payload = db.hget(prefix + "jobs:" + source, "payload");
    if (payload == null) throw new NoSuchElementException();
    try {
      return submit(
          new Request(
              old.taskType(),
              JSON.readValue(payload, Object.class),
              old.queue(),
              old.maxAttempts(),
              key,
              0L),
          source);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public void pause(String queue, boolean pause) {
    String key = prefix + "paused:" + Jobs.name(queue);
    if (pause) db.set(key, "1");
    else db.del(key);
  }

  public boolean paused(String queue) {
    return db.exists(prefix + "paused:" + Jobs.name(queue)) == 1;
  }

  public void ensureGroup(String q) {
    try {
      db.xgroupCreate(
          StreamOffset.from(prefix + "stream:" + Jobs.name(q), "0-0"),
          "taskflow",
          XGroupCreateArgs.Builder.mkstream());
    } catch (RedisCommandExecutionException e) {
      if (!e.getMessage().startsWith("BUSYGROUP")) throw e;
    }
  }

  @SuppressWarnings("unchecked")
  public Delivery read(String q, String worker) {
    var list =
        reader
            .sync()
            .xreadgroup(
                Consumer.from("taskflow", worker),
                XReadArgs.Builder.block(100).count(1),
                StreamOffset.lastConsumed(prefix + "stream:" + Jobs.name(q)));
    if (list.isEmpty()) return null;
    var msg = list.getFirst();
    return new Delivery(q, msg.getId(), worker, msg.getBody().getOrDefault("id", ""));
  }

  public Lease start(Delivery d, long lease, long timeout) {
    var result =
        run(
            prefix,
            "start",
            d.queue(),
            d.jobId(),
            d.entry(),
            d.worker(),
            "" + lease,
            "" + timeout,
            "",
            "",
            dlq,
            successTtl,
            failureTtl,
            dedupeTtl);
    if (result == null) return null;
    try {
      var a = JSON.readTree(result);
      telemetry.count("jobs_started");
      if (a.get(6).asInt() > 0) telemetry.count("recoveries");
      telemetry.duration("queue_wait", a.get(5).asLong());
      return new Lease(
          d,
          a.get(0).asText(),
          a.get(1).asText(),
          new Context(
              d.jobId(), d.queue(), a.get(2).asInt(), a.get(3).asText(), a.get(4).asLong()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public boolean finish(Lease l, String outcome, String error, long delay) {
    var d = l.delivery();
    if (!Set.of("SUCCEEDED", "FAILED", "RETRY", "PERMANENT").contains(outcome))
      throw new IllegalArgumentException();
    if (delay < 0 || delay > 86400000 || error == null || !error.matches("[a-z_]{0,64}"))
      throw new IllegalArgumentException("Use short sanitized failure codes");
    String state =
        run(
            prefix,
            "finish",
            d.queue(),
            d.jobId(),
            d.entry(),
            d.worker(),
            "" + l.context().version(),
            outcome,
            error,
            "" + delay,
            dlq,
            successTtl,
            failureTtl,
            dedupeTtl);
    telemetry.outcome(l, state);
    return state != null;
  }

  private String cursor = "0-0";

  public Delivery reclaim(String q, String owner, long idle) {
    String result = run(prefix, "claim", q, "", owner, "" + idle, cursor);
    try {
      var list = JSON.readTree(result);
      cursor = list.get(0).asText();
      if (list.size() == 1) return null;
      return new Delivery(q, list.get(1).asText(), owner, list.get(2).asText());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public boolean renew(Lease l, long lease) {
    var d = l.delivery();
    return run(
            prefix,
            "renew",
            d.queue(),
            d.jobId(),
            d.entry(),
            d.worker(),
            "" + l.context().version(),
            "" + lease)
        != null;
  }

  public void heartbeat(String q, String worker, int active) {
    run(prefix, "heartbeat", q, "", worker, "" + active);
  }

  public int promote(String q) {
    return Integer.parseInt(run(prefix, "promote", Jobs.name(q), "", failureTtl));
  }

  public List<Map<String, String>> dead(String q) {
    return db
        .xrevrange(prefix + "dead:" + Jobs.name(q), Range.unbounded(), Limit.from(100))
        .stream()
        .map(msg -> msg.getBody())
        .toList();
  }

  public JsonNode stats(String q) {
    try {
      return JSON.readTree(run(prefix, "stats", Jobs.name(q), ""));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public List<Map<String, String>> workers() {
    return db.zrevrange(prefix + "workers", 0, 999).stream()
        .map(w -> db.hgetall(prefix + "workers:" + w))
        .filter(m -> !m.isEmpty())
        .toList();
  }

  public List<JsonNode> history(String id) {
    return db.lrange(prefix + "history:" + Jobs.name(id), 0, 19).stream()
        .map(
            s -> {
              try {
                return JSON.readTree(s);
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            })
        .toList();
  }

  public boolean healthy() {
    return "PONG".equals(db.ping());
  }

  public void close() {
    telemetry.close();
    reader.close();
    connection.close();
    client.shutdown();
  }
}
