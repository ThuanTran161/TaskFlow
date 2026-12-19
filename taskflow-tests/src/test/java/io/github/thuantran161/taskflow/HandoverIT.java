package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class HandoverIT {
  private static PortBinding loopback(int port) {
    return new PortBinding(Ports.Binding.bindIp("127.0.0.1"), new ExposedPort(port));
  }

  private static RedisStore connect(GenericContainer<?> pair, int port, String region) {
    return new RedisStore(
        "redis://127.0.0.1:" + pair.getMappedPort(port), "handover", false, region, "{}");
  }

  @Test
  void plannedHandoffPreservesPayloadAndPendingEntry() throws Exception {
    try (var pair =
        new GenericContainer<>(DockerImageName.parse(System.getProperty("taskflow.redis.image")))
            .withExposedPorts(6379, 6380)
            .withCreateContainerCmdModifier(
                cmd ->
                    Objects.requireNonNull(cmd.getHostConfig())
                        .withPortBindings(List.of(loopback(6379), loopback(6380))))
            .withCommand(
                "sh",
                "-ec",
                "mkdir /data/east /data/west; redis-server --daemonize yes --dir /data/east"
                    + " --appendonly yes --repl-diskless-sync-delay 0; exec redis-server --dir"
                    + " /data/west --appendonly yes --port 6380 --replicaof 127.0.0.1 6379")) {
      pair.start();
      try (var old = connect(pair, 6379, "east");
          var next = connect(pair, 6380, "west")) {
        var generation = old.activate("none");
        old.ensureGroup("q");
        var req = new Request("export", 123, "q", 3, "one", 0L);
        var id = old.submit(req).jobId();
        var running = old.start(old.read("q", "previous"), 150, 60000);
        var barrier = old.fence(generation);
        assertFalse(old.healthy());
        assertFalse(old.finish(running, "SUCCEEDED", "", 0));
        FlowIT.waitFor(() -> barrier.equals(next.activeRegion()));
        assertEquals(
            "OK",
            pair.execInContainer("redis-cli", "-p", "6380", "REPLICAOF", "NO", "ONE")
                .getStdout()
                .strip());
        assertEquals("west:3", next.activate(barrier));
        assertTrue(next.healthy());
        assertEquals(id, next.submit(req).jobId());
        assertThrows(io.lettuce.core.RedisException.class, () -> old.submit(req));
        var delivery = new java.util.concurrent.atomic.AtomicReference<Delivery>();
        FlowIT.waitFor(
            () -> {
              delivery.set(next.reclaim("q", "replacement", 200));
              return delivery.get() != null;
            });
        var recovered = next.start(delivery.get(), 3000, 60000);
        assertEquals("123", recovered.payload());
        assertEquals(2, recovered.context().attempt());
        assertTrue(next.finish(recovered, "SUCCEEDED", "", 0));
        assertEquals(0, next.stats("q").get("pending").asInt());
      }
    }
  }
}
