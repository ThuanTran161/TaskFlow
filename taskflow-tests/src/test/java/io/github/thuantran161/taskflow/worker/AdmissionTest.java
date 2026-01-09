package io.github.thuantran161.taskflow.worker;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class AdmissionTest {
  @Test
  void shrinkDrainsExistingWorkBeforeAllowingAnotherRead() {
    var permits = new Admission(1, 4);
    assertTrue(permits.tryAcquire(4));
    permits.congested(Admission.Reason.TIMEOUT);
    permits.sample(.2, 4);
    assertEquals(2, permits.decision().limit());
    permits.sample(.2, 4);
    permits.sample(.2, 4);
    assertEquals(2, permits.decision().limit());
    permits.release(2);
    assertFalse(permits.tryAcquire());
    permits.release();
    assertTrue(permits.tryAcquire());
    permits.sample(.1, 2);
    assertEquals(3, permits.decision().limit());
    permits.sample(.99, 3);
    assertEquals(3, permits.decision().limit());
    permits.sample(.99, 3);
    assertEquals(1, permits.decision().limit());
    permits.sample(.99, 2);
    assertEquals(1, permits.decision().limit());
    permits.release(2);
    assertEquals(1, permits.availablePermits());
  }

  @Test
  void shortBurstsRecoverEvenWhenSamplingMissesActivityAndCpuIsUnavailable() {
    var permits = new Admission(2, 8);
    for (int i = 0; i < 4; i++) {
      permits.congested(Admission.Reason.REDIS);
      permits.sample(-1, 0);
    }
    assertEquals(2, permits.decision().limit());
    permits.running(2);
    permits.sample(-1, 0);
    assertEquals(2, permits.decision().limit());
    permits.sample(-1, 0);
    assertEquals(2, permits.decision().limit());
    for (int i = 0; i < 10; i++) {
      permits.running(permits.decision().limit());
      permits.sample(-1, 0);
    }
    assertEquals(8, permits.availablePermits());
    assertEquals(Admission.Reason.RECOVERY, permits.decision().reason());
  }

  @Test
  void ignoreIsolatedCpuSamplesAndNeverScaleDownAtIdle() {
    var permits = new Admission(1, 8);
    for (int i = 0; i < 20; i++) {
      permits.sample(.99, 0);
      permits.sample(.99, 8);
      permits.sample(.80, 8);
    }
    assertEquals(8, permits.availablePermits());
    assertThrows(
        IllegalArgumentException.class, () -> new Worker.Options(4, true, 1000, 100, 400, true, 5));
    assertThrows(
        IllegalArgumentException.class, () -> new Worker.Options(4, true, 1000, 100, 400, true, 0));
  }

  @Test
  void fixedLimitIgnoresCongestion() {
    var permits = new Admission(4, 4);
    permits.congested(Admission.Reason.DOWNSTREAM);
    permits.sample(1, 4);
    assertEquals(4, permits.availablePermits());
    assertEquals(Admission.Reason.FIXED, permits.decision().reason());
  }

  @Test
  void manyResizesDoNotLeakPermits() {
    var permits = new Admission(2, 32);
    var random = new java.util.Random(123);
    int held = 0;
    for (int i = 0; i < 10000; i++) {
      if (random.nextBoolean() && permits.tryAcquire()) held++;
      else if (held > 0) {
        permits.release();
        held--;
      }
      if (random.nextInt(40) == 0) permits.congested(Admission.Reason.REDIS);
      permits.sample(random.nextDouble(), held);
      int limit = permits.decision().limit();
      assertTrue(limit >= 2 && limit <= 32);
      assertEquals(limit, held + permits.availablePermits());
    }
  }
}
