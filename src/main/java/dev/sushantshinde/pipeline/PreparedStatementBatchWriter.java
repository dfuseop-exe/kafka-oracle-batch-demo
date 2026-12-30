package dev.sushantshinde.pipeline;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.List;
import javax.sql.DataSource;

/**
 * Reuses a single parameterized PreparedStatement across an entire batch:
 * ~1 initial SQL parse followed by batched executeBatch() + single commit.
 */
public final class PreparedStatementBatchWriter {

  private static final String UPDATE_SQL =
      """
      UPDATE subscriber_accounts
         SET status = ?, updated_at = ?
       WHERE account_id = ?
      """;

  private final DataSource dataSource;
  private final int batchSize;

  public PreparedStatementBatchWriter(DataSource dataSource, int batchSize) {
    this.dataSource = dataSource;
    this.batchSize = Math.max(1, batchSize);
  }

  public int flush(List<AccountEvent> events) throws SQLException {
    if (events.isEmpty()) {
      return 0;
    }
    try (Connection conn = dataSource.getConnection();
        PreparedStatement ps = conn.prepareStatement(UPDATE_SQL)) {
      conn.setAutoCommit(false);
      int pending = 0;
      int total = 0;
      for (AccountEvent evt : events) {
        ps.setString(1, evt.status());
        ps.setTimestamp(2, Timestamp.from(evt.eventTime()));
        ps.setString(3, evt.accountId());
        ps.addBatch();
        pending++;
        if (pending == batchSize) {
          total += ps.executeBatch().length;
          pending = 0;
        }
      }
      if (pending > 0) {
        total += ps.executeBatch().length;
      }
      conn.commit();
      return total;
    }
  }
}
