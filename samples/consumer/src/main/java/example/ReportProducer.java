package example;

import io.github.thuantran161.taskflow.core.Jobs.Priority;
import io.github.thuantran161.taskflow.core.Jobs.Request;
import io.github.thuantran161.taskflow.sdk.TaskFlowClient;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

public final class ReportProducer {
  private ReportProducer() {}

  public static void main(String[] args) {
    String uri = Objects.requireNonNull(System.getenv("TASKFLOW_REDIS_URI"));
    String namespace = System.getenv().getOrDefault("TASKFLOW_NAMESPACE", "taskflow");
    try (var client = new TaskFlowClient(uri, namespace)) {
      var job = new Request("report.generate", Map.of("name", "daily", "rows", 500),
          "default", 3, "sample-daily-1", 0L, Priority.HIGH);
      var receipt = client.schedule(job, Duration.ofSeconds(2));
      System.out.println(client.status(receipt.jobId()));
    }
  }
}
