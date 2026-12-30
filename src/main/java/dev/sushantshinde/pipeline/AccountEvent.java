package dev.sushantshinde.pipeline;

import java.time.Instant;

public record AccountEvent(String accountId, String status, Instant eventTime) {
  public boolean isValid() {
    return accountId != null && !accountId.isBlank() && status != null && eventTime != null;
  }
}
