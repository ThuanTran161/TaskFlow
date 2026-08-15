package io.github.thuantran161.taskflow.core;

import io.github.thuantran161.taskflow.core.Jobs.*;
import java.util.HashMap;
import java.util.Map;

public final class TaskRegistry {
  @FunctionalInterface
  public interface Handler<T> {
    void execute(T data, Context context) throws Exception;
  }

  @FunctionalInterface
  public interface Decoder {
    Object decode(String data, Class<?> type) throws Exception;
  }

  private record Binding<T>(Class<T> type, Handler<T> handler) {
    void run(Lease job, Decoder decoder) throws Exception {
      T data;
      try {
        data = type.cast(decoder.decode(job.payload(), type));
        if (data == null) throw new IllegalArgumentException();
      } catch (Exception invalid) {
        throw new PermanentFailure("Malformed payload");
      }
      handler.execute(data, job.context());
    }
  }

  private final Map<String, Binding<?>> bindings = new HashMap<>();

  public <T> TaskRegistry register(String name, Class<T> type, Handler<T> handler) {
    if (type == null
        || handler == null
        || bindings.putIfAbsent(Jobs.name(name), new Binding<>(type, handler)) != null)
      throw new IllegalArgumentException("Invalid or duplicate handler");
    return this;
  }

  public void invoke(Lease job, Decoder decoder) throws Exception {
    var binding = bindings.get(job.type());
    if (binding == null) throw new PermanentFailure("Unknown type");
    binding.run(job, decoder);
  }
}
