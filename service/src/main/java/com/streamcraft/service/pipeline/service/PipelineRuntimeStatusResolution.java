package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.model.PipelineRuntimeStatusSource;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import java.time.Instant;

/** status is the historical API mapping. Only runtimeState represents the observed execution. */
public record PipelineRuntimeStatusResolution(
        PipelineRunStatus status, PipelineRuntimeStatusSource source, RuntimeDataAvailability availability,
        String unavailableReason, PipelineRunStatus storedStatus, String runtimeState, Instant observedAt) {

    public PipelineRuntimeStatusResolution(PipelineRunStatus status, PipelineRuntimeStatusSource source,
            RuntimeDataAvailability availability, String reason) {
        this(status, source, availability, reason, status,
                source == PipelineRuntimeStatusSource.FLINK && availability == RuntimeDataAvailability.AVAILABLE
                        && status != null ? status.name() : "UNKNOWN", null);
    }

    public static PipelineRuntimeStatusResolution notRequested(PipelineRunStatus status) {
        return stored(status, "UNKNOWN", null);
    }

    static PipelineRuntimeStatusResolution stored(PipelineRunStatus status, String state, String reason) {
        return new PipelineRuntimeStatusResolution(status, PipelineRuntimeStatusSource.STORED,
                RuntimeDataAvailability.NOT_REQUESTED, reason, status, state, null);
    }

    public static PipelineRuntimeStatusResolution fromFlink(PipelineRunStatus status) {
        return new PipelineRuntimeStatusResolution(status, PipelineRuntimeStatusSource.FLINK,
                RuntimeDataAvailability.AVAILABLE, null);
    }

    static PipelineRuntimeStatusResolution live(PipelineRunStatus stored, PipelineRunStatus mapped,
            String raw, Instant observedAt) {
        return new PipelineRuntimeStatusResolution(mapped, PipelineRuntimeStatusSource.FLINK,
                RuntimeDataAvailability.AVAILABLE, null, stored, raw, observedAt);
    }

    public static PipelineRuntimeStatusResolution missingJob() {
        return missingJob(null);
    }

    static PipelineRuntimeStatusResolution missingJob(PipelineRunStatus stored) {
        return new PipelineRuntimeStatusResolution(PipelineRunStatus.FAILED, PipelineRuntimeStatusSource.FLINK_NOT_FOUND,
                RuntimeDataAvailability.NO_DATA, "JOB_NOT_FOUND", stored, "UNKNOWN", null);
    }

    public static PipelineRuntimeStatusResolution storedFallback(PipelineRunStatus status,
            RuntimeDataAvailability availability, String unavailableReason) {
        return new PipelineRuntimeStatusResolution(status, PipelineRuntimeStatusSource.STORED, availability, unavailableReason);
    }

    public static PipelineRuntimeStatusResolution storedFallback(PipelineRunStatus status, String unavailableReason) {
        return storedFallback(status, RuntimeDataAvailability.UNAVAILABLE, unavailableReason);
    }
}
