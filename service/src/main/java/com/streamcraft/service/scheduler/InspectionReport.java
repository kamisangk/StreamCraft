package com.streamcraft.service.scheduler;

import java.time.Instant;

/** Failures are counted among observed pipelines only. A missing denominator means unknown. */
public record InspectionReport(Instant observedAt, String source, String coverage, long total, long observed,
                               Long failures, String summary) {}
