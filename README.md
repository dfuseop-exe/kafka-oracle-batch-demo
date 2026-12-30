# kafka-oracle-batch-demo

Clean, sanitized Java 17 reference project illustrating the three core backend patterns showcased on [sushantshinde.tech](https://sushantshinde.tech/):

1. **Commit-gated Kafka offset acknowledgment** (`EventBatchConsumer`): valid records commit first, poison messages route to DLQ, and manual `ack` runs **only** after DB commit + DLQ confirmation both succeed.
2. **Reused `PreparedStatement` JDBC batching** (`PreparedStatementBatchWriter`): parameterized bind variables (`~1` parse call + batched `executeBatch()`).
3. **Zero-breakage dual-bin read fallback** (`DualBinFallbackStore`): reads nested relationship maps first and transparently falls back to untouched legacy flat lists.

## Local Quickstart

```bash
# Unit tests (no Docker needed)
mvn -B test

# Local Kafka (4 partitions) + Oracle Free 23ai
docker compose up -d
```

> Note: This standalone public scaffold was created in a Node-only environment without Docker, Java, or Maven installed locally. Verify `mvn -B test` and `docker compose up -d` on your machine or CI before tagging a release or linking it from your portfolio.

## License

MIT — see [LICENSE](LICENSE).
