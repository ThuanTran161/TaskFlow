package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import io.github.thuantran161.taskflow.core.Jobs;
import io.github.thuantran161.taskflow.core.RetryPolicy;
import org.junit.jupiter.api.Test;

final class JobContractTest {
  @Test
  void configuredJitterAndSaturation() {
    var policy = new RetryPolicy(1000, 2, 10000, 0.2);
    assertEquals(800, policy.delay(1, 0));
    assertEquals(1200, policy.delay(1, 1));
    assertEquals(2000, policy.delay(2, 0.5));
    assertEquals(10000, policy.delay(100, 1));
    assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, 1, 10, 0));
    assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(1, Double.NaN, 10, 0));
    assertThrows(IllegalArgumentException.class, () -> policy.delay(0, 0));
  }

  @Test
  void rejectsInvalidJobsBeforeIO() {
    assertThrows(IllegalArgumentException.class, () -> new Jobs.Request("job", null));
    assertThrows(
        IllegalArgumentException.class,
        () -> new Jobs.Request("job", 1, "bad:queue", 1, null, null));
    assertThrows(
        IllegalArgumentException.class, () -> new Jobs.Request("job", 1, "valid", 0, null, null));
    assertThrows(
        IllegalArgumentException.class, () -> new Jobs.Request("job", 1, "valid", 1, " ", null));
    assertThrows(
        IllegalArgumentException.class, () -> new Jobs.Request("job", 1, "valid", 1, null, -1L));
    assertEquals(3, new Jobs.Request("job", 1).maxAttempts());
  }
}
