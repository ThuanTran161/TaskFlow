package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import io.github.thuantran161.taskflow.core.Jobs.*;
import io.github.thuantran161.taskflow.redis.RedisStore;
import java.util.concurrent.TimeUnit;
import java.util.stream.*;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class ClusterIT {
  // Three isolated primaries share a loopback bus. Only their client ports reach the test host.
  private static String cli(GenericContainer<?> container, int port, String... args)
      throws Exception {
    String[] command =
        Stream.concat(Stream.of("redis-cli", "-p", "" + port), Stream.of(args))
            .toArray(String[]::new);
    var result = container.execInContainer(command);
    String text = result.getStdout().strip();
    assertEquals(0, result.getExitCode(), result.getStderr());
    assertFalse(text.startsWith("ERR"), text);
    return text;
  }

  @Test
  void threePrimaryRoutingAndRecovery() throws Exception {
    Integer[] ports = {7000, 7001, 7002};
    try (var container =
        new GenericContainer<>(DockerImageName.parse(System.getProperty("taskflow.redis.image")))
            .withExposedPorts(ports)
            .withCreateContainerCmdModifier(
                cmd ->
                    java.util.Objects.requireNonNull(cmd.getHostConfig())
                        .withPortBindings(
                            Stream.of(ports)
                                .map(
                                    port ->
                                        new PortBinding(
                                            Ports.Binding.bindIp("127.0.0.1"),
                                            new ExposedPort(port)))
                                .toList()))
            .withCommand(
                "sh",
                "-ec",
                "for p in 7000 7001 7002; do mkdir /data/$p; redis-server --dir /data/$p"
                    + " --cluster-enabled yes --cluster-announce-ip 127.0.0.1"
                    + " --cluster-announce-bus-port $((p+10000)) --port $p --daemonize yes; done;"
                    + " exec tail -f /dev/null")) {
      container.start();
      for (int port : ports) {
        int index = port - 7000;
        assertEquals(
            "OK",
            cli(
                container,
                port,
                "CONFIG",
                "SET",
                "cluster-announce-port",
                "" + container.getMappedPort(port)));
        assertEquals(
            "OK",
            cli(
                container,
                port,
                "CLUSTER",
                "ADDSLOTSRANGE",
                "" + (index * 16384 / 3),
                "" + ((index + 1) * 16384 / 3 - 1)));
      }
      for (int p = 7001; p <= 7002; p++)
        assertEquals(
            "OK", cli(container, 7000, "CLUSTER", "MEET", "127.0.0.1", "" + p, "" + (p + 10000)));
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      for (int port : ports) {
        while (!cli(container, port, "CLUSTER", "INFO").contains("cluster_state:ok")) {
          if (System.nanoTime() > end) fail(cli(container, port, "CLUSTER", "NODES"));
          Thread.sleep(200);
        }
      }
      String seed = "redis://127.0.0.1:" + container.getMappedPort(7000);
      for (String namespace : java.util.List.of("alpha", "beta", "gamma")) {
        try (var store = new RedisStore(seed, namespace, true, "", "{}")) {
          String q = "reports";
          store.ensureGroup(q);
          var req = new Request("task", 1, q, 3, "key", 0L, Priority.HIGH);
          String id = store.submit(req).jobId();
          assertEquals(id, store.submit(req).jobId());
          var first = store.start(store.read(q, "A"), 5000, 5000);
          assertTrue(store.renew(first, 5000));
          assertTrue(store.finish(first, "RETRY", "handler_failure", 1));
          FlowIT.waitFor(() -> store.promote(q) == 1);
          var second = store.start(store.read(q, "B"), 5000, 5000);
          assertEquals(2, second.context().attempt());
          assertTrue(store.finish(second, "SUCCEEDED", "", 0));
          assertEquals(State.SUCCEEDED, store.status(id).status());
          assertEquals(id, store.submit(req).jobId());
          assertEquals(2, store.history(id).size());
          assertEquals(0, store.stats(q).get("pending").asInt());
        }
      }
    }
  }
}
