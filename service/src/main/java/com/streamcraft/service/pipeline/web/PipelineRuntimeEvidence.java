package com.streamcraft.service.pipeline.web;

import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.service.PipelineRuntimeStatusResolution;
import java.time.Instant;

/** Read-time hints only. Every command rechecks identity and ownership on the server. */
public record PipelineRuntimeEvidence(String runtimeState, String runtimeReason, PipelineRunStatus storedStatus,
        Instant observedAt, boolean canRun, boolean canStop, boolean canDelete) {
    public static PipelineRuntimeEvidence of(PipelineRuntimeStatusResolution resolution) {
        String state = resolution.runtimeState();
        boolean inactive = switch (state) {
            case "NOT_RUN", "STOPPED", "FINISHED", "CANCELED", "FAILED" -> true;
            default -> false;
        };
        return new PipelineRuntimeEvidence(state, resolution.unavailableReason(), resolution.storedStatus(),
                resolution.observedAt(), inactive, "RUNNING".equals(state), inactive);
    }
}
