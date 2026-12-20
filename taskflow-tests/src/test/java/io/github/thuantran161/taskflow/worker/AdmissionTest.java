package io.github.thuantran161.taskflow.worker;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class AdmissionTest {
  @Test
  void shrinkDrainsExistingWorkBeforeAllowingAnotherRead() {
    var permits = new Admission(4);
    assertTrue(permits.tryAcquire(4));
    permits.congested();
    permits.sample(.2, 4);
    assertEquals(2, permits.limit());
    permits.release(2);
    assertFalse(permits.tryAcquire());
    permits.release();
    assertTrue(permits.tryAcquire());
    permits.sample(.1, 2);
    assertEquals(3, permits.limit());
    permits.sample(.99, 3);
    assertEquals(1, permits.limit());
    permits.sample(.99, 2);
    assertEquals(1, permits.limit());
    permits.release(2);
    assertEquals(1, permits.availablePermits());
  }
}
