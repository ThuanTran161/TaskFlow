package io.github.thuantran161.taskflow.redis;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class RuntimeSecretsTest {
  @Test
  void fileSecretsFailClosed(@TempDir Path directory) throws Exception {
    var file = directory.resolve("secret");
    var env = Map.of("TOKEN_FILE", file.toString());
    assertThrows(
        IllegalArgumentException.class, () -> RuntimeSecrets.read(env, "TOKEN", "fallback"));
    for (String invalid : new String[] {"   ", "one\ntwo"}) {
      Files.writeString(file, invalid);
      assertThrows(IllegalArgumentException.class, () -> RuntimeSecrets.read(env, "TOKEN", null));
    }
    Files.writeString(file, "private\r\n");
    assertEquals("private", RuntimeSecrets.read(env, "TOKEN", null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RuntimeSecrets.read(
                Map.of("TOKEN_FILE", file.toString(), "TOKEN", "x"), "TOKEN", null));
  }

  @Test
  void refusesInsecurePeerVerificationBeforeConnecting() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new RedisStore("rediss://127.0.0.1:1?verifyPeer=NONE", "it"));
    var error =
        assertThrows(
            IllegalArgumentException.class,
            () -> new RedisStore("redis://user:private@invalid:badport", "it"));
    assertFalse(error.toString().contains("private"));
    assertNull(error.getCause());
  }
}
