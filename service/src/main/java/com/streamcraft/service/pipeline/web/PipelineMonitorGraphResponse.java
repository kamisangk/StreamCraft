package com.streamcraft.service.pipeline.web;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;

/** Display-only projection. Never pass arbitrary DSL objects, configuration or samples to the monitor. */
public record PipelineMonitorGraphResponse(String jobId, Long revision, List<Node> nodes, List<Edge> edges,
        String unavailableReason) {
    public record Node(String id, String name, String displayName, String type, String operator, Position ui) {}
    public record Position(double x, double y) {}
    public record Edge(String id, String sourceNodeId, String sourcePortId, String targetNodeId, String targetPortId) {}

    public static PipelineMonitorGraphResponse unavailable(String jobId) {
        return unavailable(jobId, "UNVERIFIED_REVISION");
    }

    public static PipelineMonitorGraphResponse unavailable(String jobId, String reason) {
        return new PipelineMonitorGraphResponse(jobId, null, List.of(), List.of(), reason);
    }

    public static PipelineMonitorGraphResponse from(String jobId, long revision, JsonNode root) {
        List<Node> nodes = new ArrayList<>();
        List<Edge> edges = new ArrayList<>();
        for (JsonNode node : root.path("nodes")) {
            JsonNode ui = node.path("ui");
            nodes.add(new Node(node.path("id").textValue(), node.path("name").textValue(),
                    node.path("displayName").textValue(), node.path("type").textValue(),
                    node.path("operator").textValue(), new Position(ui.path("x").asDouble(120), ui.path("y").asDouble(120))));
        }
        for (JsonNode edge : root.path("edges")) {
            edges.add(new Edge(edge.path("id").textValue(), edge.path("sourceNodeId").textValue(),
                    edge.path("sourcePortId").textValue(), edge.path("targetNodeId").textValue(),
                    edge.path("targetPortId").textValue()));
        }
        return new PipelineMonitorGraphResponse(jobId, revision, nodes, edges, null);
    }
}
