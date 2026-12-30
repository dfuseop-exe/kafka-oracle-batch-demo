package dev.sushantshinde.pipeline;

import java.util.ArrayList;
import java.util.List;

/**
 * Commit-gated manual offset acknowledgment:
 * ack.run() executes ONLY after both the valid DB batch commit AND every DLQ send confirm.
 */
public final class EventBatchConsumer {

  @FunctionalInterface
  public interface BatchPersister {
    void commitBatch(List<AccountEvent> validEvents);
  }

  @FunctionalInterface
  public interface DlqPublisher {
    boolean sendAndConfirmAll(List<String> poisonPayloads);
  }

  @FunctionalInterface
  public interface EventDecoder {
    AccountEvent decode(String rawPayload);
  }

  private final EventDecoder decoder;
  private final BatchPersister persister;
  private final DlqPublisher dlqPublisher;

  public EventBatchConsumer(
      EventDecoder decoder, BatchPersister persister, DlqPublisher dlqPublisher) {
    this.decoder = decoder;
    this.persister = persister;
    this.dlqPublisher = dlqPublisher;
  }

  public boolean onBatch(List<String> rawPayloads, Runnable acknowledge) {
    List<AccountEvent> valid = new ArrayList<>();
    List<String> toDlq = new ArrayList<>();

    for (String payload : rawPayloads) {
      try {
        AccountEvent evt = decoder.decode(payload);
        if (evt != null && evt.isValid()) {
          valid.add(evt);
        } else {
          toDlq.add(payload);
        }
      } catch (RuntimeException malformed) {
        toDlq.add(payload);
      }
    }

    if (!valid.isEmpty()) {
      persister.commitBatch(valid);
    }

    if (!toDlq.isEmpty() && !dlqPublisher.sendAndConfirmAll(toDlq)) {
      // Do NOT acknowledge — keep offset uncommitted so the batch retries cleanly.
      return false;
    }

    acknowledge.run();
    return true;
  }
}
