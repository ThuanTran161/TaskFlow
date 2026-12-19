package io.github.thuantran161.taskflow.core;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import javax.sql.DataSource;

/** Atomically record a receipt and apply a relational effect on the same connection. */
public final class JdbcEffects {
  private JdbcEffects() {}

  @FunctionalInterface
  public interface Write {
    /**
     * Use this transaction only. Do not commit, close, or call external APIs from this callback.
     */
    void apply(Connection transaction) throws SQLException;
  }

  public enum Outcome {
    APPLIED,
    ALREADY_APPLIED
  }

  public static Outcome once(DataSource source, String operation, String key, Write effect)
      throws SQLException {
    Jobs.name(operation);
    if (key == null || key.isBlank() || key.length() > 256)
      throw new IllegalArgumentException("Invalid effect key");
    Objects.requireNonNull(effect);
    try (var connection = source.getConnection()) {
      if (!connection.getAutoCommit())
        throw new SQLException("Expected a fresh auto-commit connection");
      connection.setAutoCommit(false);
      try {
        try (var receipt =
            connection.prepareStatement(
                "INSERT INTO taskflow_receipts (operation_name,effect_key) VALUES (?,?)")) {
          receipt.setString(1, operation);
          receipt.setString(2, key);
          receipt.executeUpdate();
        } catch (SQLException failure) {
          // PostgreSQL and H2 report a unique-key violation with SQLSTATE 23505.
          if (!"23505".equals(failure.getSQLState())) throw failure;
          connection.rollback();
          return Outcome.ALREADY_APPLIED;
        }
        effect.apply(connection);
        connection.commit();
        return Outcome.APPLIED;
      } catch (SQLException | RuntimeException | Error failure) {
        try {
          connection.rollback();
        } catch (SQLException rollback) {
          failure.addSuppressed(rollback);
        }
        throw failure;
      }
    }
  }
}
