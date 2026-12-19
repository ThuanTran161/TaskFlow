package io.github.thuantran161.taskflow.examples;

import io.github.thuantran161.taskflow.redis.RedisStore;

public final class Admin {
  private Admin() {}

  public static void main(String[] args) {
    if (args.length != 2
        && !(args.length == 3 && java.util.Set.of("replay", "limit").contains(args[0])))
      throw new IllegalArgumentException(
          "Usage: status|history ID, dead|stats|pause|resume QUEUE, replay ID KEY, limit QUEUE"
              + " RATE, region show, activate EXPECTED");
    try (var store = RedisStore.open()) {
      System.out.println(
          switch (args[0]) {
            case "region" -> store.activeRegion();
            case "activate" -> store.activate(args[1]);
            case "fence" -> store.fence(args[1]);
            case "limit" -> {
              if (args.length != 3) throw new IllegalArgumentException("Rate required");
              store.rateLimit(args[1], Integer.parseInt(args[2]));
              yield store.stats(args[1]).toString();
            }
            case "pause", "resume" -> {
              store.pause(args[1], args[0].equals("pause"));
              yield "paused=" + store.paused(args[1]);
            }
            case "replay" -> {
              if (args.length != 3) throw new IllegalArgumentException("Replay key required");
              yield store.replay(args[1], args[2]).jobId();
            }
            case "status" -> store.status(args[1]).toString();
            case "history" -> RedisStore.encode(store.history(args[1]));
            case "dead" -> RedisStore.encode(store.dead(args[1]));
            case "stats" -> store.stats(args[1]).toString();
            default -> throw new IllegalArgumentException("Unknown command");
          });
    }
  }
}
