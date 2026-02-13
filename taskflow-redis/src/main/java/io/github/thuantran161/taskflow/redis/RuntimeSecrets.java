package io.github.thuantran161.taskflow.redis;

import java.io.IOException;
import java.nio.file.*;
import java.util.Map;

/** Read a single-line secret once at startup. Never silently fall back on a broken mount. */
final class RuntimeSecrets {
  private RuntimeSecrets() {}

  static String read(String name, String fallback) {
    return read(System.getenv(), name, fallback);
  }

  static String read(Map<String, String> env, String name, String fallback) {
    String file = env.get(name + "_FILE");
    String value = env.get(name);
    if (file != null) {
      if (value != null) throw new IllegalArgumentException("Conflicting sources for " + name);
      try {
        value = Files.readString(Path.of(file)).stripTrailing();
      } catch (IOException | InvalidPathException e) {
        throw new IllegalArgumentException("Cannot read " + name + "_FILE");
      }
    }
    if (value == null) return fallback;
    if (value.isBlank() || value.contains("\n") || value.contains("\r"))
      throw new IllegalArgumentException("Invalid " + name);
    return value;
  }
}
