package io.github.thuantran161.taskflow.redis;

import com.fasterxml.jackson.databind.*;
import io.github.thuantran161.taskflow.core.*;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.lettuce.core.*;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.cluster.*;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

public final class RedisStore implements Client, ExecutionStore, AutoCloseable {
  public static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
  private static final String LUA = resource("/lua/jobs.lua");
  private final AbstractRedisClient client;
  private final String scriptDigest;
  private final StatefulConnection<String, String> connection;
  private final RedisClusterCommands<String, String> db;
  private final String region;
  private final String timeouts;
  private final String prefix;
  private final int capacity;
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
        configuredUri(), System.getenv().getOrDefault("TASKFLOW_NAMESPACE", "taskflow"));
  }

  public static String configuredUri() {
    return RuntimeSecrets.read("TASKFLOW_REDIS_URI", "redis://127.0.0.1:6379");
  }

  private static RedisURI address(String raw, boolean tlsRequired) {
    RedisURI address;
    try {
      var uri = java.net.URI.create(raw.strip());
      String scheme = uri.getScheme();
      if (Set.of("redis", "rediss").contains(scheme)) {
        if (uri.getHost() == null || uri.getPort() == 0 || uri.getPort() > 65535)
          throw new IllegalArgumentException();
      } else if (!Set.of("redis-sentinel", "rediss-sentinel").contains(scheme)) {
        throw new IllegalArgumentException();
      }
      address = RedisURI.create(uri);
    } catch (RuntimeException invalid) {
      // Parser exceptions can include the entire URI and credentials.
      throw new IllegalArgumentException("Invalid Redis URI");
    }
    if (tlsRequired && !address.isSsl()) throw new IllegalArgumentException("Redis TLS required");
    if (address.isSsl() && address.getVerifyMode() != SslVerifyMode.FULL)
      throw new IllegalArgumentException("Redis certificate and hostname verification required");
    address.setTimeout(Duration.ofSeconds(3));
    if (!address.getSentinels().isEmpty()) {
      String password = RuntimeSecrets.read("TASKFLOW_SENTINEL_PASSWORD", null);
      String user = System.getenv("TASKFLOW_SENTINEL_USER");
      if (user != null && password == null)
        throw new IllegalArgumentException("Missing Sentinel password");
      for (var sentinel : address.getSentinels()) {
        sentinel.applySsl(address);
        if (password != null) {
          sentinel.applyAuthentication(
              RedisURI.Builder.redis(sentinel.getHost())
                  .withAuthentication(user == null ? "default" : user, password)
                  .build());
        }
      }
    }
    return address;
  }

  public RedisStore(String uri, String namespace) {
    this(
        uri,
        namespace,
        clusterMode(),
        System.getenv().getOrDefault("TASKFLOW_REGION", ""),
        System.getenv().getOrDefault("TASKFLOW_TIMEOUTS", "{}"));
  }

  private static boolean clusterMode() {
    String mode = System.getenv().getOrDefault("TASKFLOW_REDIS_MODE", "standalone");
    return switch (mode) {
      case "standalone" -> false;
      case "cluster" -> true;
      default -> throw new IllegalArgumentException("Unknown Redis mode");
    };
  }

  public RedisStore(String uri, String namespace, boolean cluster, String region, String timeouts) {
    this(
        uri,
        namespace,
        cluster,
        region,
        timeouts,
        Integer.parseInt(System.getenv().getOrDefault("TASKFLOW_MAX_OUTSTANDING", "0")));
  }

  public RedisStore(
      String uri, String namespace, boolean cluster, String region, String timeouts, int capacity) {
    if (capacity < 0) throw new IllegalArgumentException("Invalid outstanding job limit");
    this.capacity = capacity;
    Jobs.name(namespace);
    prefix = cluster ? "{" + namespace + "}:" : namespace + ":";
    this.region = region.isEmpty() ? "" : Jobs.name(region);
    if (!Set.of("true", "false").contains(dlq))
      throw new IllegalArgumentException("Invalid DLQ option");
    try {
      var limits = JSON.readTree(timeouts);
      if (!limits.isObject() || limits.size() > 128)
        throw new IllegalArgumentException("Expected task timeout map");
      limits
          .properties()
          .forEach(
              entry -> {
                Jobs.name(entry.getKey());
                JsonNode n = entry.getValue();
                if (!n.isIntegralNumber()
                    || !n.canConvertToLong()
                    || n.asLong() < 50
                    || n.asLong() > 86400000)
                  throw new IllegalArgumentException("Invalid task timeout");
              });
      this.timeouts = encode(limits);
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid task timeouts", e);
    }
    String ca = System.getenv("TASKFLOW_REDIS_CA_FILE");
    boolean required =
        switch (System.getenv().getOrDefault("TASKFLOW_REDIS_REQUIRE_TLS", "false")) {
          case "true" -> true;
          case "false" -> ca != null;
          default -> throw new IllegalArgumentException("Invalid TASKFLOW_REDIS_REQUIRE_TLS");
        };
    var ssl = SslOptions.builder();
    if (ca != null) ssl.trustManager(new File(ca));
    // Commas delimit Sentinel endpoints within a single URI, or separate Cluster seed URIs.
    var seeds =
        Arrays.stream(cluster ? uri.split(",", -1) : new String[] {uri})
            .map(s -> address(s, required))
            .toList();
    if (seeds.stream().map(RedisURI::isSsl).distinct().count() > 1)
      throw new IllegalArgumentException("Mixed Redis transports");
    if (cluster) {
      var c = RedisClusterClient.create(seeds);
      c.setOptions(
          ClusterClientOptions.builder()
              .sslOptions(ssl.build())
              .requestQueueSize(1024)
              .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
              .topologyRefreshOptions(
                  ClusterTopologyRefreshOptions.builder()
                      .enablePeriodicRefresh(Duration.ofSeconds(30))
                      .build())
              .build());
      client = c;
      try {
        var link = c.connect();
        // Lettuce opens slot connections lazily. With REJECT_COMMANDS a cold route
        // can reject even the first valid write. Connect to this namespace's owner
        // up front without buffering or retrying mutations during an outage.
        var owner = link.getPartitions().getPartitionBySlot(SlotHash.getSlot(prefix));
        if (owner == null) throw new RedisException("No primary for namespace");
        var target = owner.getUri();
        link.getConnection(target.getHost(), target.getPort());
        connection = link;
        db = link.sync();
      } catch (RuntimeException e) {
        client.shutdown();
        throw e;
      }
    } else {
      if (seeds.size() != 1) throw new IllegalArgumentException("Standalone mode expects one URI");
      var c = RedisClient.create(seeds.getFirst());
      c.setOptions(
          ClientOptions.builder()
              .sslOptions(ssl.build())
              .requestQueueSize(1024)
              .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
              .build());
      client = c;
      try {
        var link = c.connect();
        connection = link;
        db = link.sync();
      } catch (RuntimeException e) {
        client.shutdown();
        throw e;
      }
    }
    scriptDigest = db.digest(LUA);
  }

  private static String resource(String name) {
    try (var in = RedisStore.class.getResourceAsStream(name)) {
      return new String(Objects.requireNonNull(in).readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Order matches the declared KEYS table in jobs.lua. Never route a script without keys.
  private String run(String... args) {
    return JobTracing.storage(args[1], () -> executeScript(args));
  }

  private String executeScript(String[] args) {
    String op = args[1], q = Jobs.name(args[2]), id = args[3];
    String stream = prefix + "stream:" + q, job = prefix + "jobs:" + id;
    String mapping = op.equals("submit") ? args[8] : null;
    if (mapping != null && !mapping.isEmpty() && !mapping.startsWith(prefix + "dedupe:"))
      throw new IllegalStateException("Invalid mapping");
    String worker = op.equals("heartbeat") ? Jobs.name(args[4]) : "";
    var keys =
        new ArrayList<>(
            List.of(
                job,
                stream,
                prefix + "delayed:" + q,
                prefix + "dead:" + q,
                prefix + "retry:" + q,
                mapping == null || mapping.isEmpty() ? prefix + "dedupe:unused" : mapping,
                prefix + "workers",
                prefix + "workers:" + worker,
                prefix + "history:" + id,
                prefix + "paused:" + q,
                prefix + "region",
                stream + ":high",
                stream + ":low",
                prefix + "rotation:" + q,
                prefix + "rate:" + q,
                prefix + "limit:" + q));
    if (op.equals("submit") && !args[14].isEmpty()) keys.add(cronKey(q, args[14]));
    if (op.equals("promote")) {
      for (var candidate : db.zrange(prefix + "delayed:" + q, 0, 63))
        keys.add(prefix + "jobs:" + candidate);
    }
    args[0] = region;
    String[] declared = keys.toArray(String[]::new);
    String result = eval(declared, args);
    // A keyed terminal write must declare its mapping in the namespace slot. The first
    // pass returns the key before mutation, so the second pass rechecks the grant.
    if ((op.equals("finish") || op.equals("start"))
        && result != null
        && result.startsWith("MAP:")) {
      String required = result.substring(4);
      if (!required.startsWith(prefix + "dedupe:"))
        throw new IllegalStateException("Invalid dedupe mapping");
      declared[5] = required;
      result = eval(declared, args);
      if (result != null && result.startsWith("MAP:"))
        throw new IllegalStateException("Dedupe mapping changed");
    }
    return result;
  }

  private String eval(String[] declared, String[] args) {
    try {
      return db.evalsha(scriptDigest, ScriptOutputType.VALUE, declared, args);
    } catch (RedisNoScriptException coldCache) {
      return db.eval(LUA, ScriptOutputType.VALUE, declared, args);
    }
  }

  public String activate(String expected) {
    if (region.isEmpty()) throw new IllegalStateException("Set TASKFLOW_REGION before activation");
    return run(prefix, "activate", "control", "", expected);
  }

  public String fence(String expected) {
    if (region.isEmpty()) throw new IllegalStateException("Set TASKFLOW_REGION before fencing");
    return run(prefix, "fence", "control", "", expected);
  }

  public String activeRegion() {
    return Objects.requireNonNullElse(db.get(prefix + "region"), "none");
  }

  public void rateLimit(String q, int perSecond) {
    if (perSecond < 0 || perSecond > 100000) throw new IllegalArgumentException("Invalid rate");
    run(prefix, "limit", q, "", Integer.toString(perSecond));
  }

  public long clock() {
    return Long.parseLong(run(prefix, "time", "control", ""));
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

  private String cronKey(String queue, String name) {
    return prefix + "cron:" + Jobs.name(queue) + ":" + Jobs.name(name);
  }

  public long lastRun(String queue, String name) {
    String value = db.get(cronKey(queue, name));
    return value == null ? -1 : Long.parseLong(value);
  }

  public Optional<Submission> fire(Request request, String name, long expected, long instant) {
    if (request.idempotencyKey() != null
        || request.delayMs() != 0
        || instant < 0
        || instant <= expected) throw new IllegalArgumentException("Invalid occurrence");
    return Optional.ofNullable(submit(request, "", Jobs.name(name), expected, instant));
  }

  private Submission submit(Request r, String original) {
    return submit(r, original, "", 0, 0);
  }

  private Submission submit(
      Request r, String original, String schedule, long expected, long instant) {
    return JobTracing.produce(() -> enqueue(r, original, schedule, expected, instant));
  }

  private Submission enqueue(
      Request r, String original, String schedule, long expected, long instant) {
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
    String fingerprint =
        hash(
            encode(
                r.priority() == Priority.NORMAL
                    ? List.of(payload, r.delayMs(), r.maxAttempts())
                    : List.of(payload, r.delayMs(), r.maxAttempts(), r.priority())));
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
            JobTracing.traceId(),
            dedupe,
            fingerprint,
            "" + r.delayMs(),
            original,
            r.priority().name(),
            original.isEmpty() ? id : status(original).effectKey(),
            schedule,
            "" + expected,
            "" + instant,
            "" + capacity,
            JobTracing.parent());
    if ("FULL".equals(result)) {
      telemetry.count("admission_rejected");
      throw new QueueFull();
    }
    if (result == null) {
      if (schedule.isEmpty()) throw new IllegalStateException("Missing submission result");
      return null;
    }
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
        h.get("originalJobId"),
        Priority.valueOf(h.getOrDefault("priority", "NORMAL")),
        h.getOrDefault("effectKey", id));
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
              0L,
              old.priority()),
          source);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public void pause(String queue, boolean pause) {
    run(prefix, pause ? "pause" : "resume", queue, "");
  }

  public boolean paused(String queue) {
    return db.exists(prefix + "paused:" + Jobs.name(queue)) == 1;
  }

  public void ensureGroup(String q) {
    run(prefix, "group", q, "");
  }

  public Delivery read(String q, String worker) {
    var result = run(prefix, "poll", q, "", Jobs.name(worker));
    if (result == null) return null;
    try {
      var msg = JSON.readTree(result);
      return new Delivery(
          q,
          msg.get(0).asText(),
          worker,
          msg.get(1).asText(),
          Priority.valueOf(msg.get(2).asText()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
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
            dedupeTtl,
            d.priority().name(),
            timeouts);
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
              d.jobId(),
              d.queue(),
              a.get(2).asInt(),
              a.get(3).asText(),
              a.get(4).asLong(),
              a.get(7).asText(),
              a.get(8).asLong()),
          a.path(9).asText(""));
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
            dedupeTtl,
            d.priority().name());
    telemetry.outcome(l, state);
    return state != null;
  }

  private final Map<String, String> cursors = new java.util.concurrent.ConcurrentHashMap<>();

  public Delivery reclaim(String q, String owner, long idle) {
    if (idle < 0) throw new IllegalArgumentException("Negative idle time");
    for (Priority priority : Priority.values()) {
      String name = q + ":" + priority;
      String result =
          run(
              prefix,
              "claim",
              q,
              "",
              Jobs.name(owner),
              "" + idle,
              cursors.getOrDefault(name, "0-0"),
              priority.name());
      if (result == null) return null;
      try {
        var list = JSON.readTree(result);
        cursors.put(name, list.get(0).asText());
        if (list.size() > 1)
          return new Delivery(q, list.get(1).asText(), owner, list.get(2).asText(), priority);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return null;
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
            "" + lease,
            "",
            "",
            "",
            "",
            "",
            "",
            d.priority().name())
        != null;
  }

  public void heartbeat(String q, String worker, int active) {
    run(prefix, "heartbeat", q, "", worker, "" + active);
  }

  public void heartbeat(
      String q, String worker, int active, int minimum, int current, int maximum, String reason) {
    run(
        prefix,
        "heartbeat",
        q,
        "",
        worker,
        "" + active,
        "" + minimum,
        "" + current,
        "" + maximum,
        Jobs.name(reason));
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

  /** Transport-independent snapshot for HTTP, SSE and STOMP clients. */
  public Map<String, Long> queueCounts(String q) {
    var counts = new LinkedHashMap<String, Long>();
    stats(q)
        .properties()
        .forEach(entry -> counts.put(entry.getKey(), entry.getValue().longValue()));
    return Collections.unmodifiableMap(counts);
  }

  public JsonNode stats(String q) {
    try {
      return JSON.readTree(run(prefix, "stats", Jobs.name(q), ""));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public List<Map<String, String>> workers() {
    var ids = db.zrange(prefix + "workers", ZRange.byIndex(0, 999).rev());
    var result = new ArrayList<Map<String, String>>();
    // Keep script work bounded and explicitly declare every hash for cluster routing.
    for (int i = 0; i < ids.size(); i += 64) {
      var keys =
          ids.subList(i, Math.min(ids.size(), i + 64)).stream()
              .map(worker -> prefix + "workers:" + Jobs.name(worker))
              .toArray(String[]::new);
      List<List<String>> rows =
          db.eval(
              "local r={} for i,k in ipairs(KEYS) do r[i]=redis.call('HGETALL',k) end return r",
              ScriptOutputType.MULTI,
              keys);
      for (var row : rows) {
        if (row.isEmpty()) continue;
        var record = new HashMap<String, String>();
        for (int j = 0; j < row.size(); j += 2) record.put(row.get(j), row.get(j + 1));
        result.add(record);
      }
    }
    return List.copyOf(result);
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
    return "OK".equals(run(prefix, "health", "control", ""));
  }

  public void close() {
    telemetry.close();

    connection.close();
    client.shutdown();
  }
}
