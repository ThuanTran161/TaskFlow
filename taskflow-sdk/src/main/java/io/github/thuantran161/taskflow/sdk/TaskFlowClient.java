package io.github.thuantran161.taskflow.sdk;

import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.time.Duration;

public final class TaskFlowClient implements AutoCloseable, Client {
  private final RedisStore store;

  public static TaskFlowClient open() {
    return new TaskFlowClient(
        RedisStore.configuredUri(), System.getenv().getOrDefault("TASKFLOW_NAMESPACE", "taskflow"));
  }

  public TaskFlowClient(String uri, String namespace) {
    store = new RedisStore(uri, namespace);
  }

  public Submission submit(Request request) {
    return store.submit(request);
  }

  public Submission schedule(Request r, Duration delay) {
    return submit(
        new Request(
            r.taskType(),
            r.payload(),
            r.queue(),
            r.maxAttempts(),
            r.idempotencyKey(),
            delay.toMillis(),
            r.priority()));
  }

  public Status status(String jobId) {
    return store.status(jobId);
  }

  public void close() {
    store.close();
  }
}
