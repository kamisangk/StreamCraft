package com.streamcraft.service.pipeline.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.service.pipeline.model.NodeMetrics;
import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.model.RuntimeDataAvailability;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;

/** Totals at the Core collectors. A sink observation precedes external delivery. */
public record BoundaryMetrics(Long sourceOutputRecords, Long sinkInputRecords,
        int measuredSources, Integer sourceCount, int measuredSinks, Integer sinkCount,
        Integer nodeCount, boolean complete) {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final BoundaryMetrics UNKNOWN = new BoundaryMetrics(null, null, 0, null, 0, null, null, false);

    static BoundaryMetrics read(String definition, PipelineMetrics metrics) {
        if (definition == null) return UNKNOWN;
        try {
            var nodes = JSON.readTree(definition).path("nodes");
            if (!nodes.isArray()) return UNKNOWN;
            var countOnly = new BoundaryMetrics(null, null, 0, null, 0, null, nodes.size(), false);
            var measured = new HashMap<String, NodeMetrics>();
            if (metrics != null && metrics.getNodeMetrics() != null
                    && (metrics.getCollectionStatus() == RuntimeDataAvailability.AVAILABLE
                    || metrics.getCollectionStatus() == RuntimeDataAvailability.PARTIAL)) {
                for (var value : metrics.getNodeMetrics()) {
                    if (value == null || measured.put(value.getNodeId(), value) != null) return countOnly;
                }
            }
            var ids = new HashSet<String>();
            var sources = new Direction();
            var sinks = new Direction();
            boolean complete = true;
            for (var node : nodes) {
                String id = node.path("id").asText("");
                if (id.isBlank() || !ids.add(id)) return countOnly;
                NodeMetrics metric = measured.get(id);
                boolean valid = metric != null && (metric.getCollectionStatus() == RuntimeDataAvailability.AVAILABLE
                        || metric.getCollectionStatus() == RuntimeDataAvailability.PARTIAL
                        && "NODE_METRICS_PARTIALLY_EXPOSED".equals(metric.getUnavailableReason()));
                Long input = valid ? metric.getInputRecords() : null;
                Long output = valid ? metric.getOutputRecords() : null;
                switch (node.path("type").asText()) {
                    case "SOURCE" -> sources.add(output);
                    case "SINK" -> sinks.add(input);
                    case "TRANSFORM" -> complete &= input != null && input >= 0 && output != null && output >= 0;
                    default -> { return countOnly; }
                }
            }
            return new BoundaryMetrics(sources.total(), sinks.total(), sources.measured, sources.expected,
                    sinks.measured, sinks.expected, nodes.size(), complete && sources.total() != null && sinks.total() != null);
        } catch (IOException invalidDefinition) {
            return UNKNOWN;
        }
    }

    static BoundaryMetrics aggregate(List<BoundaryMetrics> values) {
        if (values.isEmpty()) return UNKNOWN;
        var sources = new Direction();
        var sinks = new Direction();
        int nodes = 0;
        boolean rolesKnown = true;
        boolean complete = true;
        for (var value : values) {
            if (value.nodeCount == null) return UNKNOWN;
            nodes += value.nodeCount;
            if (value.sourceCount == null || value.sinkCount == null) {
                rolesKnown = false;
                continue;
            }
            complete &= value.complete;
            sources.include(value.sourceOutputRecords, value.measuredSources, value.sourceCount);
            sinks.include(value.sinkInputRecords, value.measuredSinks, value.sinkCount);
        }
        if (!rolesKnown) return new BoundaryMetrics(null, null, 0, null, 0, null, nodes, false);
        return new BoundaryMetrics(sources.total(), sinks.total(), sources.measured, sources.expected,
                sinks.measured, sinks.expected, nodes, complete && sources.total() != null && sinks.total() != null);
    }

    private static final class Direction {
        int measured;
        int expected;
        long sum;
        boolean missing;

        void add(Long value) {
            include(value, value == null || value < 0 ? 0 : 1, 1);
        }

        void include(Long value, int observed, int count) {
            measured += observed;
            expected += count;
            if (value == null || value < 0 || value > Long.MAX_VALUE - sum) missing = true;
            else sum += value;
        }

        Long total() {
            return !missing && expected > 0 && measured == expected ? sum : null;
        }
    }
}
