package com.streamcraft.service.ai.service;

import java.time.Instant;
import java.util.Map;

/** Only fixed labels and numerical facts may cross the assistant boundary. */
public record StatusEvidence(
        Instant observedAt,
        String source,
        String coverage,
        String reason,
        Long pipelineId,
        String storedStatus,
        String rawState,
        String status,
        Map<String, Metric> metrics,
        Map<String, Long> counts,
        String target) {

    public record Metric(boolean available, Long value) {
        static Metric of(Long value) {
            return new Metric(value != null, value);
        }
    }
}
