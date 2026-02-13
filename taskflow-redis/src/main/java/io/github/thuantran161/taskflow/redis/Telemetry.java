package io.github.thuantran161.taskflow.redis;

import com.sun.net.httpserver.HttpServer;
import io.github.thuantran161.taskflow.core.Jobs.Lease;
import io.micrometer.core.instrument.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.*;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.LoggerFactory;

public final class Telemetry implements AutoCloseable {
  private MeterRegistry metrics = new SimpleMeterRegistry();
  private HttpServer server;
  public final AtomicInteger active = new AtomicInteger();
  public final AtomicInteger capacity = new AtomicInteger();
  public final AtomicInteger ceiling = new AtomicInteger();
  public final AtomicInteger floor = new AtomicInteger();
  public volatile long lastBeat = System.currentTimeMillis();

  public void bind(MeterRegistry registry, RedisStore store, String queue) {
    metrics = registry;
    metrics.gauge("taskflow.worker.active", active);
    metrics.gauge("taskflow.worker.capacity", capacity);
    metrics.gauge("taskflow.worker.capacity.min", floor);
    metrics.gauge("taskflow.worker.capacity.max", ceiling);
    metrics.gauge("taskflow.queue.depth", store, s -> s.stats(queue).path("ready").asDouble());
    metrics.gauge(
        "taskflow.worker.heartbeat.age.seconds",
        this,
        s -> (System.currentTimeMillis() - s.lastBeat) / 1000.0);
    for (String metric :
        new String[] {
          "jobs_submitted",
          "jobs_started",
          "jobs_retried",
          "jobs_failed",
          "jobs_succeeded",
          "jobs_dead_lettered",
          "recoveries",
          "execution_timeouts",
          "stale_completions_rejected"
        }) metrics.counter("taskflow_" + metric);
  }

  public void count(String name) {
    metrics.counter("taskflow_" + name).increment();
  }

  public void duration(String name, long ms) {
    metrics.timer("taskflow_" + name + "_duration").record(ms, TimeUnit.MILLISECONDS);
  }

  void outcome(Lease l, String state) {
    if (state == null) {
      count("stale_completions_rejected");
      return;
    }
    switch (state) {
      case "SUCCEEDED" -> count("jobs_succeeded");
      case "DEAD_LETTER" -> {
        count("jobs_failed");
        count("jobs_dead_lettered");
      }
      case "FAILED" -> count("jobs_failed");
      case "RETRY_WAIT" -> count("jobs_retried");
      default -> {
        return;
      }
    }
    LoggerFactory.getLogger(Telemetry.class)
        .info(
            "jobId={} taskType={} queue={} workerId={} attempt={} traceId={} state={}",
            l.context().jobId(),
            l.type(),
            l.delivery().queue(),
            l.delivery().worker(),
            l.context().attempt(),
            l.context().traceId(),
            state);
  }

  public void serve(RedisStore store, String queue) {
    var port = Integer.parseInt(System.getenv().getOrDefault("TASKFLOW_METRICS_PORT", "0"));
    if (port == 0) return;
    String bearer = RuntimeSecrets.read("TASKFLOW_METRICS_TOKEN", null);
    boolean demo = "demo".equals(System.getenv("TASKFLOW_AUTH_MODE"));
    if (!demo && (bearer == null || bearer.isBlank() || bearer.length() < 32))
      throw new IllegalArgumentException("Set TASKFLOW_METRICS_TOKEN (32+ characters)");
    var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    bind(registry, store, queue);
    try {
      server =
          HttpServer.create(
              new InetSocketAddress(
                  System.getenv().getOrDefault("TASKFLOW_METRICS_HOST", "127.0.0.1"), port),
              8);
      server.createContext(
          "/actuator/",
          exchange -> {
            String path = exchange.getRequestURI().getPath();
            int status = 200;
            String value;
            try {
              if (path.equals("/actuator/prometheus")) {
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                if (!demo
                    && (authorization == null
                        || !java.security.MessageDigest.isEqual(
                            ("Bearer " + bearer).getBytes(StandardCharsets.UTF_8),
                            authorization.getBytes(StandardCharsets.UTF_8)))) {
                  status = 401;
                  value = "Unauthorized";
                } else value = registry.scrape();
              } else if (path.equals("/actuator/health")) {
                boolean up = store.healthy();
                status = up ? 200 : 503;
                value = up ? "UP" : "DOWN";
              } else {
                status = 404;
                value = "Unknown endpoint";
              }
            } catch (RuntimeException failure) {
              status = 503;
              value = "DOWN";
            }
            var body = value.getBytes(StandardCharsets.UTF_8);
            exchange
                .getResponseHeaders()
                .set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(status, body.length);
            try (var out = exchange.getResponseBody()) {
              out.write(body);
            }
          });
      server.start();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public void close() {
    if (server != null) {
      server.stop(0);
      metrics.close();
    }
  }
}
