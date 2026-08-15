package io.github.thuantran161.taskflow.server;

import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.lettuce.core.RedisException;
import java.util.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

@SpringBootApplication
public class TaskFlowServer {
  public static void main(String[] args) {
    SpringApplication.run(TaskFlowServer.class, args);
  }

  @Bean
  RedisStore store(io.micrometer.core.instrument.MeterRegistry metrics) {
    RedisStore redis = RedisStore.open();
    redis.telemetry.bind(metrics, redis, System.getenv().getOrDefault("TASKFLOW_QUEUE", "default"));
    return redis;
  }

  @Bean
  HealthIndicator taskflowRedis(RedisStore store) {
    return () -> {
      try {
        return (store.healthy() ? Health.up() : Health.down()).build();
      } catch (RedisException unavailable) {
        // Return DOWN directly. An error dispatch can be rejected by the JWT filter.
        return Health.down().build();
      }
    };
  }
}

@RestController
@RequestMapping("/api/v1")
class JobsController {
  private final RedisStore store;
  private final com.fasterxml.jackson.databind.ObjectMapper json;

  JobsController(RedisStore store, com.fasterxml.jackson.databind.ObjectMapper json) {
    this.store = store;
    this.json = json;
  }

  private Request read(java.io.InputStream body) throws java.io.IOException {
    var bytes = body.readNBytes(98305);
    if (bytes.length > 98304)
      throw new org.springframework.web.server.ResponseStatusException(
          HttpStatus.PAYLOAD_TOO_LARGE);
    try {
      var request = json.readValue(bytes, Request.class);
      if (request == null) throw new IllegalArgumentException();
      return request;
    } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid job");
    }
  }

  @PostMapping(value = "/jobs", consumes = MediaType.APPLICATION_JSON_VALUE)
  @ResponseStatus(HttpStatus.ACCEPTED)
  Submission submit(java.io.InputStream body) throws java.io.IOException {
    return store.submit(read(body));
  }

  @PostMapping(value = "/jobs/scheduled", consumes = MediaType.APPLICATION_JSON_VALUE)
  @ResponseStatus(HttpStatus.ACCEPTED)
  Submission schedule(java.io.InputStream body) throws java.io.IOException {
    var request = read(body);
    if (request.delayMs() == 0) throw new IllegalArgumentException();
    return store.submit(request);
  }

  @GetMapping("/workers")
  List<Map<String, String>> workers() {
    return store.workers();
  }

  @GetMapping("/queues/{queue}/stats")
  com.fasterxml.jackson.databind.JsonNode stats(@PathVariable("queue") String queue) {
    return store.stats(queue);
  }

  @GetMapping("/jobs/{id}")
  Status status(@PathVariable("id") String id) {
    return store.status(id);
  }

  @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
  @ResponseStatus(HttpStatus.BAD_REQUEST)
  Map<String, String> invalid() {
    return Map.of("error", "invalid_request");
  }

  @ExceptionHandler(Conflict.class)
  @ResponseStatus(HttpStatus.CONFLICT)
  Map<String, String> conflict() {
    return Map.of("error", "idempotency_conflict");
  }

  @ExceptionHandler(QueueFull.class)
  ResponseEntity<Map<String, String>> full() {
    return ResponseEntity.status(429)
        .header("Retry-After", "1")
        .body(Map.of("error", "queue_full"));
  }

  @ExceptionHandler(NoSuchElementException.class)
  @ResponseStatus(HttpStatus.NOT_FOUND)
  Map<String, String> missing() {
    return Map.of("error", "job_not_found");
  }

  @ExceptionHandler(io.lettuce.core.RedisException.class)
  @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
  Map<String, String> unavailable() {
    return Map.of("error", "store_unavailable");
  }
}
