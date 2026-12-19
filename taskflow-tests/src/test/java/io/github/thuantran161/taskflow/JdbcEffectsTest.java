package io.github.thuantran161.taskflow;

import static org.junit.jupiter.api.Assertions.*;

import io.github.thuantran161.taskflow.core.JdbcEffects;
import io.github.thuantran161.taskflow.core.JdbcEffects.Outcome;
import java.nio.file.*;
import java.sql.SQLException;
import java.util.concurrent.*;
import java.util.stream.IntStream;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

class JdbcEffectsTest {
  @Test
  void exactlyOneRowDespiteRollbackAndConcurrentDelivery() throws Exception {
    var ds = new JdbcDataSource();
    ds.setURL("jdbc:h2:mem:receipts;MODE=PostgreSQL");
    try (var keeper = ds.getConnection();
        var sql = keeper.createStatement()) {
      sql.execute(
          Files.readString(
              Path.of(System.getProperty("basedir"), "..", "scripts", "receipts.sql")));
      sql.execute("CREATE TABLE reports (id INT)");
      JdbcEffects.Write insert =
          tx -> {
            try (var statement = tx.createStatement()) {
              statement.executeUpdate("INSERT INTO reports VALUES (42)");
            }
          };
      assertThrows(
          SQLException.class,
          () ->
              JdbcEffects.once(
                  ds,
                  "report",
                  "key",
                  tx -> {
                    insert.apply(tx);
                    throw new SQLException("Interrupted write");
                  }));
      try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
        var calls =
            IntStream.range(0, 20)
                .mapToObj(i -> threads.submit(() -> JdbcEffects.once(ds, "report", "key", insert)))
                .toList();
        int writes = 0;
        for (var call : calls) if (call.get(10, TimeUnit.SECONDS) == Outcome.APPLIED) writes++;
        assertEquals(1, writes);
      }
      try (var rows = sql.executeQuery("SELECT COUNT(*) FROM reports")) {
        assertTrue(rows.next());
        assertEquals(1, rows.getInt(1));
      }
      // A business constraint violation must propagate even with the same SQLSTATE.
      assertThrows(
          SQLException.class,
          () ->
              JdbcEffects.once(
                  ds,
                  "report",
                  "key2",
                  tx -> {
                    throw new SQLException("business constraint", "23505");
                  }));
    }
  }
}
