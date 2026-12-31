package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import java.util.function.Function;

public record PipelineRuntimeSnapshot(
        Pipeline pipeline,
        PipelineMetrics metrics,
        PipelineRuntimeStatusResolution statusResolution,
        BoundaryMetrics boundary,
        Long durationMillis) {

    public PipelineRuntimeSnapshot(Pipeline pipeline, PipelineMetrics metrics, PipelineRuntimeStatusResolution resolution,
                                   Long durationMillis) {
        this(pipeline, metrics, resolution, BoundaryMetrics.read(pipeline.getDefinitionJson(), metrics), durationMillis);
    }

    public PipelineRuntimeSnapshot(Pipeline pipeline, PipelineMetrics metrics, PipelineRuntimeStatusResolution resolution) {
        this(pipeline, metrics, resolution, metrics == null ? null : metrics.getDuration());
    }

    public PipelineRuntimeSnapshot(Pipeline pipeline, PipelineMetrics metrics) {
        this(
                pipeline,
                metrics,
                PipelineRuntimeStatusResolution.notRequested(pipeline.getLastRunStatus()));
    }

    public boolean metricsAvailable() {
        return metrics != null
                && metrics.getNodeMetrics() != null
                && !metrics.getNodeMetrics().isEmpty()
                && (metrics.getCollectionStatus() == RuntimeDataAvailability.AVAILABLE
                || metrics.getCollectionStatus() == RuntimeDataAvailability.PARTIAL);
    }

    public RuntimeDataAvailability metricsCollectionStatus() {
        return metrics == null || metrics.getCollectionStatus() == null
                ? RuntimeDataAvailability.NOT_REQUESTED
                : metrics.getCollectionStatus();
    }

    public String metricsUnavailableReason() {
        return metrics == null ? null : metrics.getUnavailableReason();
    }

    public boolean runtimeStatusAvailable() {
        return statusResolution != null
                && statusResolution.availability() == RuntimeDataAvailability.AVAILABLE;
    }

    public RuntimeDataAvailability runtimeStatusAvailability() {
        return statusResolution == null || statusResolution.availability() == null
                ? RuntimeDataAvailability.NOT_REQUESTED
                : statusResolution.availability();
    }

    public String runtimeStatusSource() {
        return statusResolution == null || statusResolution.source() == null
                ? null
                : statusResolution.source().name();
    }

    public String runtimeStatusUnavailableReason() {
        return statusResolution == null ? null : statusResolution.unavailableReason();
    }

    // Legacy operator subtotals. Business volume uses the separate boundary projection.
    public Long totalInputRecords() {
        return subtotal(NodeMetrics::getInputRecords);
    }

    public Long totalOutputRecords() {
        return subtotal(NodeMetrics::getOutputRecords);
    }

    private Long subtotal(Function<NodeMetrics, Long> counter) {
        if (!metricsAvailable()) return null;
        Long sum = null;
        for (NodeMetrics node : metrics.getNodeMetrics()) {
            Long value = counter.apply(node);
            if (value != null) {
                if (value < 0 || sum != null && value > Long.MAX_VALUE - sum) return null;
                sum = sum == null ? value : sum + value;
            }
        }
        return sum;
    }

    public Integer nodeCount() {
        return boundary.nodeCount();
    }
}
