package dev.sushantshinde.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class EventBatchConsumerTest {

  @Test
  void acknowledgesOnlyAfterCommitAndConfirmedDlq() {
    AtomicInteger committed = new AtomicInteger();
    AtomicBoolean acked = new AtomicBoolean(false);

    EventBatchConsumer consumer =
        new EventBatchConsumer(
            raw ->
                raw.startsWith("ok:")
                    ? new AccountEvent(raw.substring(3), "ACTIVE", Instant.EPOCH)
                    : null,
            batch -> committed.addAndGet(batch.size()),
            poison -> true);

    boolean done = consumer.onBatch(List.of("ok:A1", "bad", "ok:A2"), () -> acked.set(true));

    assertTrue(done);
    assertEquals(2, committed.get());
    assertTrue(acked.get());
  }

  @Test
  void skipsAcknowledgeWhenDlqConfirmationFails() {
    AtomicBoolean acked = new AtomicBoolean(false);

    EventBatchConsumer consumer =
        new EventBatchConsumer(
            raw -> null,
            batch -> {},
            poison -> false);

    boolean done = consumer.onBatch(List.of("poison"), () -> acked.set(true));

    assertFalse(done);
    assertFalse(acked.get());
  }

  @Test
  void dualBinReadsNestedFirstThenFallsBackToLegacy() {
    DualBinFallbackStore store = new DualBinFallbackStore();
    var v2 =
        store.readEffective(
            new DualBinFallbackStore.DualRecord(
                List.of(Map.of("id", "9001", "role", "OWNER")), List.of("8001")));
    assertEquals("OWNER", v2.get(0).relationship());

    var legacy =
        store.readEffective(new DualBinFallbackStore.DualRecord(List.of(), List.of("8001")));
    assertEquals("LEGACY_UNSPECIFIED", legacy.get(0).relationship());
  }
}
