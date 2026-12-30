package dev.sushantshinde.pipeline;

import java.util.List;
import java.util.Map;

/**
 * Zero-downtime dual-bin read fallback pattern:
 * prefers nested relationship maps while keeping legacy flat string lists untouched.
 */
public final class DualBinFallbackStore {

  public record RelationshipEntry(String targetId, String relationship) {}

  public record DualRecord(
      List<Map<String, String>> nestedV2, List<String> legacyFlat) {}

  public List<RelationshipEntry> readEffective(DualRecord record) {
    if (record == null) {
      return List.of();
    }
    if (record.nestedV2() != null && !record.nestedV2().isEmpty()) {
      return record.nestedV2().stream()
          .map(
              m ->
                  new RelationshipEntry(
                      m.getOrDefault("id", ""), m.getOrDefault("role", "UNSPECIFIED")))
          .toList();
    }
    if (record.legacyFlat() == null || record.legacyFlat().isEmpty()) {
      return List.of();
    }
    return record.legacyFlat().stream()
        .map(id -> new RelationshipEntry(id, "LEGACY_UNSPECIFIED"))
        .toList();
  }
}
