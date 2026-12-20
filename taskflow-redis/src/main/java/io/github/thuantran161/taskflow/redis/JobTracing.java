package io.github.thuantran161.taskflow.redis;

import io.github.thuantran161.taskflow.core.Jobs;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import java.util.List;
import java.util.function.Supplier;

/** Uses the application's SDK or Java agent. Never forward baggage or payloads to Redis. */
public final class JobTracing {
  private JobTracing() {}

  private static final TextMapGetter<String> GETTER =
      new TextMapGetter<>() {
        public Iterable<String> keys(String value) {
          return List.of("traceparent");
        }

        public String get(String value, String key) {
          return "traceparent".equals(key) ? value : null;
        }
      };

  private static Tracer tracer() {
    return GlobalOpenTelemetry.getTracer("io.github.thuantran161.taskflow");
  }

  static String traceId() {
    var span = Span.current().getSpanContext();
    return span.isValid() ? span.getTraceId() : Jobs.id();
  }

  static String parent() {
    var span = Span.current().getSpanContext();
    return span.isValid()
        ? "00-" + span.getTraceId() + "-" + span.getSpanId() + "-" + span.getTraceFlags().asHex()
        : "";
  }

  static Jobs.Submission produce(Supplier<Jobs.Submission> action) {
    return scoped(
        tracer().spanBuilder("taskflow.submit").setSpanKind(SpanKind.PRODUCER).startSpan(), action);
  }

  static String storage(String operation, Supplier<String> action) {
    if (!Span.current().isRecording()) return action.get();
    return scoped(
        tracer()
            .spanBuilder("taskflow.redis." + operation)
            .setSpanKind(SpanKind.CLIENT)
            .setAttribute("db.system", "redis")
            .startSpan(),
        action);
  }

  public static void consume(Jobs.Lease lease, Runnable action) {
    var parent =
        W3CTraceContextPropagator.getInstance()
            .extract(Context.root(), lease.traceParent(), GETTER);
    var span =
        tracer()
            .spanBuilder("taskflow.execute")
            .setParent(parent)
            .setSpanKind(SpanKind.CONSUMER)
            .setAttribute("taskflow.attempt", (long) lease.context().attempt())
            .setAttribute("messaging.message.id", lease.context().jobId())
            .startSpan();
    scoped(
        span,
        () -> {
          action.run();
          return null;
        });
  }

  public static void result(String result) {
    var span = Span.current();
    span.setAttribute("taskflow.outcome", result);
    if (!"SUCCEEDED".equals(result)) span.setStatus(StatusCode.ERROR);
  }

  private static <T> T scoped(Span span, Supplier<T> action) {
    var scope = span.makeCurrent();
    try {
      return action.get();
    } catch (RuntimeException | Error failure) {
      span.setStatus(StatusCode.ERROR);
      throw failure;
    } finally {
      scope.close();
      span.end();
    }
  }
}
