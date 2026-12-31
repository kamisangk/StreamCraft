package com.streamcraft.service.overview.web;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.service.BoundaryMetrics;
import java.time.Instant;
import java.util.List;

public record OverviewResponse(
        Summary summary,
        RuntimeSnapshot runtimeSnapshot,
        List<RuntimeTargetCapacity> runtimeTargetCapacities,
        List<PipelineRow> pipelines) {

    public record Summary(
            int totalRuntimeTargets,
            int connectedRuntimeTargets,
            int totalPipelines,
            int runningPipelines,
            int stoppedPipelines,
            int unhealthyPipelines,
            Instant latestSubmittedAt,
            int unknownPipelines,
            int failedPipelines,
            int notRunPipelines,
            int verifyingPipelines,
            int transitioningPipelines) {
    }

    public record RuntimeSnapshot(
            Long totalInputRecords,
            Long totalOutputRecords,
            int includedPipelineCount,
            int missingPipelineCount,
            @JsonUnwrapped BoundaryMetrics boundary) {
    }

    public record RuntimeTargetCapacity(
            Long runtimeTargetId,
            String runtimeTargetName,
            String runtimeTargetStatus,
            int totalSlots,
            int availableSlots,
            int usedSlots,
            Integer usagePercent,
            String statusMessage) {
    }

    public record PipelineRow(
            Long pipelineId,
            String pipelineName,
            List<String> sourceLabels,
            List<String> sinkLabels,
            String runStatus,
            String runtimeTargetLabel,
            Long durationMillis,
            boolean metricsAvailable,
            String metricsUnavailableReason,
            Instant updatedAt,
            String metricsCollectionStatus,
            String runtimeStatusAvailability,
            boolean runtimeStatusAvailable,
            String runtimeStatusSource,
            String runtimeStatusUnavailableReason,
            String runtimeState,
            String runtimeReason,
            PipelineRunStatus storedStatus,
            Instant observedAt,
            Instant sampledAt,
            String metricsReason,
            @JsonUnwrapped BoundaryMetrics boundary) {

        public PipelineRow(
                Long pipelineId,
                String pipelineName,
                List<String> sourceLabels,
                List<String> sinkLabels,
                String runStatus,
                String runtimeTargetLabel,
                Long durationMillis,
                boolean metricsAvailable,
                String metricsUnavailableReason,
                Instant updatedAt) {
            this(
                    pipelineId,
                    pipelineName,
                    sourceLabels,
                    sinkLabels,
                    runStatus,
                    runtimeTargetLabel,
                    durationMillis,
                    metricsAvailable,
                    metricsUnavailableReason,
                    updatedAt,
                    metricsAvailable ? "AVAILABLE" : "NOT_REQUESTED",
                    "NOT_REQUESTED",
                    false,
                    null,
                    null,
                    "UNKNOWN", null, null, null, null, null, null);
        }
    }
}
