package com.streamcraft.service.scheduler;

import java.time.Instant;

/** Failures are counted among observed pipelines only. A missing denominator means unknown. */
public record InspectionReport(Instant observedAt, String source, String coverage, long total, long observed,
                               Long failures, String summary, String rawState, String reason) {
    public InspectionReport(Instant observedAt, String source, String coverage, long total, long observed,
                            Long failures, String summary) {
        this(observedAt, source, coverage, total, observed, failures, summary, null, null);
    }
}
