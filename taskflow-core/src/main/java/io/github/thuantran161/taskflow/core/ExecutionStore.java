package io.github.thuantran161.taskflow.core;

import io.github.thuantran161.taskflow.core.Jobs.*;

public interface ExecutionStore {
  Delivery read(String queue, String worker);

  Lease start(Delivery delivery, long leaseMs, long timeoutMs);

  boolean finish(Lease lease, String outcome, String error, long delayMs);
}
