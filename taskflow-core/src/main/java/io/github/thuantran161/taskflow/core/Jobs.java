package io.github.thuantran161.taskflow.core;

import java.time.Instant;
import java.util.UUID;

public final class Jobs {
  private Jobs() {}

  public enum State {
    QUEUED,
    RUNNING,
    SUCCEEDED,
    SCHEDULED,
    RETRY_WAIT,
    FAILED,
    DEAD_LETTER
  }

  public record Request(
      String taskType,
      Object payload,
      String queue,
      Integer maxAttempts,
      String idempotencyKey,
      Long delayMs) {
    public Request {
      name(taskType);
      queue = name(queue == null ? "default" : queue);
      maxAttempts = maxAttempts == null ? 3 : maxAttempts;
      delayMs = delayMs == null ? 0 : delayMs;
      if (payload == null
          || maxAttempts < 1
          || maxAttempts > 100
          || delayMs < 0
          || delayMs > 31536000000L
          || (idempotencyKey != null
              && (idempotencyKey.isBlank() || idempotencyKey.length() > 256)))
        throw new IllegalArgumentException("Invalid request");
    }

    public Request(String type, Object data) {
      this(type, data, null, null, null, null);
    }
  }

  public static String name(String value) {
    if (value == null || !value.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"))
      throw new IllegalArgumentException("Invalid name");
    return value;
  }

  public record Submission(String jobId) {}

  public record Status(
      String jobId,
      String taskType,
      String queue,
      State status,
      int attempt,
      int maxAttempts,
      Instant createdAt,
      Instant scheduledAt,
      Instant startedAt,
      Instant completedAt,
      String lastError,
      String traceId,
      String originalJobId) {}

  public record Context(String jobId, String queue, int attempt, String traceId, long version) {}

  public record Delivery(String queue, String entry, String worker, String jobId) {}

  public record Lease(Delivery delivery, String type, String payload, Context context) {}

  public interface Client {
    Submission submit(Request request);

    Status status(String id);
  }

  public static String id() {
    return UUID.randomUUID().toString();
  }

  public static final class Conflict extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  public static final class PermanentFailure extends Exception {
    private static final long serialVersionUID = 1L;

    public PermanentFailure(String reason) {
      super(reason);
    }
  }
}
