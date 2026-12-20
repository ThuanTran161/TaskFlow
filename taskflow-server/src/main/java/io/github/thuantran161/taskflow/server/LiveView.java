package io.github.thuantran161.taskflow.server;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.thuantran161.taskflow.core.Jobs;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.security.Principal;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.messaging.simp.annotation.SendToUser;
import org.springframework.messaging.simp.annotation.SubscribeMapping;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
class LiveView implements AutoCloseable {
  private final RedisStore redis;
  private final String queue = Jobs.name(System.getenv().getOrDefault("TASKFLOW_QUEUE", "default"));
  private final Semaphore clients = new Semaphore(64);
  private final ExecutorService streams = Executors.newVirtualThreadPerTaskExecutor();
  private final ScheduledExecutorService publisher =
      Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().factory());
  private Snapshot cached;
  private long nextSample;

  record Snapshot(
      long observedAt, String queue, JsonNode stats, List<Map<String, String>> workers) {}

  LiveView(RedisStore redis, OpsSocket socket, SimpMessagingTemplate stomp) {
    this.redis = redis;
    publisher.scheduleWithFixedDelay(
        () -> {
          if (!socket.active()) return;
          try {
            var data = snapshot();
            stomp.convertAndSend("/topic/overview", data.stats());
            stomp.convertAndSend("/topic/workers", data.workers());
          } catch (RuntimeException failure) {
            redis.telemetry.count("snapshot_failures");
          }
        },
        1,
        2,
        TimeUnit.SECONDS);
  }

  @MessageMapping("/refresh")
  @SendToUser(value = "/queue/snapshot", broadcast = false)
  public Snapshot refresh() {
    return snapshot();
  }

  @SubscribeMapping("/snapshot")
  public synchronized Snapshot snapshot() {
    if (cached == null || System.nanoTime() - nextSample >= 0) {
      var stats = redis.stats(queue);
      var workers =
          redis.workers().stream().filter(w -> queue.equals(w.get("queue"))).limit(100).toList();
      cached = new Snapshot(System.currentTimeMillis(), queue, stats, workers);
      nextSample = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
    }
    return cached;
  }

  @GetMapping(value = "/api/v1/ops/events", produces = "text/event-stream")
  SseEmitter overview(Principal user) {
    return stream(user, this::snapshot);
  }

  @GetMapping(value = "/api/v1/jobs/{id}/events", produces = "text/event-stream")
  SseEmitter status(@PathVariable("id") String id, Principal user) {
    if (id.length() > 64 || !id.matches("[A-Za-z0-9][A-Za-z0-9_.-]*"))
      throw new org.springframework.web.server.ResponseStatusException(
          org.springframework.http.HttpStatus.BAD_REQUEST);
    return stream(user, () -> redis.status(id));
  }

  private SseEmitter stream(Principal user, Supplier<?> sample) {
    long end = System.currentTimeMillis() + 300000;
    if (user instanceof JwtAuthenticationToken token)
      end = Math.min(end, token.getToken().getExpiresAt().toEpochMilli());
    final long until = end;
    if (!clients.tryAcquire())
      throw new org.springframework.web.server.ResponseStatusException(
          org.springframework.http.HttpStatus.TOO_MANY_REQUESTS);
    var emitter = new SseEmitter(301000L);
    var closed = new AtomicBoolean();
    emitter.onCompletion(() -> closed.set(true));
    emitter.onTimeout(() -> closed.set(true));
    emitter.onError(error -> closed.set(true));
    try {
      Object initial = sample.get();
      streams.submit(
          () -> {
            try {
              Object value = initial;
              while (!closed.get() && System.currentTimeMillis() < until) {
                emitter.send(
                    SseEmitter.event()
                        .name("snapshot")
                        .data(value, org.springframework.http.MediaType.APPLICATION_JSON));
                if (value instanceof Jobs.Status job && job.completedAt() != null) break;
                Thread.sleep(2000);
                if (!closed.get() && System.currentTimeMillis() < until) value = sample.get();
              }
              emitter.complete();
            } catch (InterruptedException stopped) {
              Thread.currentThread().interrupt();
              emitter.complete();
            } catch (java.io.IOException disconnected) {
              /* Servlet handles disconnects. */
            } catch (RuntimeException failure) {
              redis.telemetry.count("snapshot_failures");
              emitter.completeWithError(failure);
            } finally {
              clients.release();
            }
          });
    } catch (RuntimeException failure) {
      clients.release();
      throw failure;
    }
    return emitter;
  }

  @ExceptionHandler(java.io.IOException.class)
  void disconnected() {
    /* Response already closed by the streaming client. */
  }

  @ExceptionHandler(NoSuchElementException.class)
  @ResponseStatus(org.springframework.http.HttpStatus.NOT_FOUND)
  void unknownJob() {}

  @ExceptionHandler(io.lettuce.core.RedisException.class)
  @ResponseStatus(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE)
  void unavailable() {}

  public void close() {
    publisher.shutdownNow();
    streams.shutdownNow();
  }
}
