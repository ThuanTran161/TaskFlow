package io.github.thuantran161.taskflow.examples;

import io.github.thuantran161.taskflow.core.Jobs;
import io.github.thuantran161.taskflow.core.TaskRegistry;
import io.github.thuantran161.taskflow.redis.RedisStore;
import io.github.thuantran161.taskflow.worker.Worker;
import java.nio.file.*;

public final class ReportWorker {
  private ReportWorker() {}

  public record Report(String name, int rows, int workMs, int failures) {}

  private static void generate(Report report, Jobs.Context ctx) throws Exception {
    if (report.name() == null
        || report.name().isBlank()
        || report.rows() < 1
        || report.rows() > 1000000
        || report.workMs() < 0
        || report.workMs() > 10000
        || report.failures() < 0) throw new Jobs.PermanentFailure("Invalid report");
    if (ctx.attempt() <= report.failures()) throw new java.io.IOException("Demo failure");

    var directory =
        Files.createDirectories(
            Path.of(System.getenv().getOrDefault("TASKFLOW_REPORT_DIR", "target/reports")));
    // Publish a complete file through an atomic hard link. A redelivery cannot replace an existing
    // report.
    Path destination = directory.resolve(ctx.effectKey() + ".csv");
    Path temporary = Files.createTempFile(directory, "report-", ".tmp");
    try {
      long n = report.rows();
      Files.writeString(
          temporary,
          "rows,sum,mean\n" + n + "," + (n * (n + 1) / 2) + "," + ((n + 1) / 2.0) + "\n");
      try {
        Files.createLink(destination, temporary);
      } catch (FileAlreadyExistsException duplicate) {
        if (Files.mismatch(destination, temporary) != -1)
          throw new Jobs.PermanentFailure("Report conflict");
      }
    } finally {
      Files.deleteIfExists(temporary);
    }
    // Simulate downstream latency after publication to expose the pre-ACK crash window.
    if (report.workMs() > 0) Thread.sleep(report.workMs());
  }

  public static void main(String[] args) {
    var registry =
        new TaskRegistry().register("report.generate", Report.class, ReportWorker::generate);
    String queue = System.getenv().getOrDefault("TASKFLOW_QUEUE", "default");
    try (var redis = RedisStore.open();
        var worker = new Worker(redis, registry, queue)) {
      redis.telemetry.serve(redis, queue);
      Runtime.getRuntime().addShutdownHook(new Thread(worker::close));
      worker.run();
    }
  }
}
