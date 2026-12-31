package com.streamcraft.service.pipeline.monitor.web;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.service.BoundaryMetrics;
import java.time.Instant;
import java.util.List;

public record GlobalTaskMonitorResponse(
        Summary summary,
        List<StatusBucket> statusDistribution,
        List<TaskCard> cards,
        RuntimeSnapshot runtimeSnapshot,
        Metadata metadata) {

    public record Summary(
            int totalTasks,
            int runningTasks,
            int failedTasks,
            int stoppedTasks,
            int connectedRuntimeTargets,
            int totalRuntimeTargets,
            int totalSlots,
            int usedSlots,
            int availableSlots,
            Integer healthScore,
            int unknownTasks,
            int notRunTasks,
            int verifyingTasks,
            int transitioningTasks) {
    }

    public record StatusBucket(
            String monitorStatus,
            int count) {
    }

    public record TaskCard(
            Long pipelineId,
            String pipelineName,
            String runStatus,
            String monitorStatus,
            String runtimeTargetLabel,
            String jobId,
            Long durationMillis,
            Long totalInputRecords,
            Long totalOutputRecords,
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

        public Integer nodeCount() { return boundary.nodeCount(); }

        public TaskCard(
                Long pipelineId,
                String pipelineName,
                String runStatus,
                String monitorStatus,
                String runtimeTargetLabel,
                String jobId,
                Long durationMillis,
                Long totalInputRecords,
                Long totalOutputRecords,
                int nodeCount,
                boolean metricsAvailable,
                String metricsUnavailableReason,
                Instant updatedAt) {
            this(
                    pipelineId,
                    pipelineName,
                    runStatus,
                    monitorStatus,
                    runtimeTargetLabel,
                    jobId,
                    durationMillis,
                    totalInputRecords,
                    totalOutputRecords,
                    metricsAvailable,
                    metricsUnavailableReason,
                    updatedAt,
                    metricsAvailable ? "AVAILABLE" : "NOT_REQUESTED",
                    "NOT_REQUESTED",
                    false,
                    null,
                    null,
                    "UNKNOWN", null, null, null, null, null, new BoundaryMetrics(null, null, 0, null, 0, null, nodeCount, false));
        }
    }

    public record RuntimeSnapshot(
            Long totalInputRecords,
            Long totalOutputRecords,
            int includedPipelineCount,
            int missingPipelineCount,
            @JsonUnwrapped BoundaryMetrics boundary) {
    }

    public record Metadata(
            Instant lastRefreshAt,
            int totalCardCount,
            int skippedLiveMetricsCount) {
    }
}
