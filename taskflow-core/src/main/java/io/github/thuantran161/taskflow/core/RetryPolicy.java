package io.github.thuantran161.taskflow.core;

public record RetryPolicy(long initial, double factor, long cap, double jitter) {
  public RetryPolicy {
    if (initial < 1
        || cap < initial
        || cap > 86400000
        || !Double.isFinite(factor)
        || factor < 1
        || !Double.isFinite(jitter)
        || jitter < 0
        || jitter > 1) throw new IllegalArgumentException("Invalid retry bounds");
  }

  public long delay(int attempt, double sample) {
    if (attempt < 1 || sample < 0 || sample > 1 || !Double.isFinite(sample))
      throw new IllegalArgumentException();
    double base = Math.min(cap, initial * Math.pow(factor, attempt - 1));
    return Math.max(1, Math.min(cap, Math.round(base * (1 + jitter * (2 * sample - 1)))));
  }

  public static RetryPolicy configured() {
    var env = System.getenv();
    return new RetryPolicy(
        Long.parseLong(env.getOrDefault("TASKFLOW_RETRY_MS", "1000")),
        Double.parseDouble(env.getOrDefault("TASKFLOW_MULTIPLIER", "2")),
        Long.parseLong(env.getOrDefault("TASKFLOW_RETRY_CAP_MS", "60000")),
        Double.parseDouble(env.getOrDefault("TASKFLOW_JITTER", "0.2")));
  }
}
