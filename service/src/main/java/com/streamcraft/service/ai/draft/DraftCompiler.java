package com.streamcraft.service.ai.draft;

import static com.streamcraft.shared.port.RuntimePortContract.MATCHED_PORT;
import static com.streamcraft.shared.port.RuntimePortContract.RECORDS_PORT;
import static com.streamcraft.shared.port.RuntimePortContract.REJECTED_PORT;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.service.ai.model.ModelGateway;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport.RuntimeEdgeDescriptor;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import org.springframework.stereotype.Service;

@Service
public final class DraftCompiler {
    public record Result(JsonNode definition, String nodeId, String beforeExpression, String expression) {}

    private final PipelineDefinitionService definitions;
    private final ModelGateway model;

    public DraftCompiler(PipelineDefinitionService definitions, ModelGateway model) {
        this.definitions = definitions;
        this.model = model;
    }

    public Result compile(String instruction, String targetNodeId, JsonNode definition, Locale locale) {
        Result result;
        PipelinePlan plan;
        if (definition == null) {
            if (targetNodeId != null) throw new IllegalArgumentException();
            plan = interpret(instruction, null, locale);
            result = new Result(preview(plan.expression()), "filter-1", null, plan.expression());
        } else {
            JsonNode working = definition.deepCopy();
            JsonNode filter = select(working, targetNodeId);
            String before = filter.path("config").path("condition").textValue();
            if (before == null) throw new IllegalArgumentException();
            plan = interpret(instruction, before, locale);
            ((ObjectNode) filter.get("config")).put("condition", plan.expression());
            String id = filter.path("id").textValue();
            validatePatch(working, id);
            // The only edit returned to Studio is a compare-and-replace of the original condition.
            result = new Result(null, id, before, plan.expression());
        }
        return result;
    }

    private PipelinePlan interpret(String instruction, String before, Locale locale) {
        PipelinePlan template = PipelinePlan.template(instruction, before);
        if (template != null) return template;
        var request = DraftIntent.project(instruction, before != null);
        var result = model.plan(request, locale);
        if ("OK".equals(result.code()) && request.plan().equals(result.plan())) return result.plan();
        if ("INVALID_RESPONSE".equals(result.code())) throw new IllegalArgumentException();
        throw new IllegalStateException();
    }

    private static JsonNode select(JsonNode graph, String target) {
        JsonNode selected = null;
        for (var node : graph.path("nodes")) {
            if ("FILTER".equals(node.path("operator").textValue())
                    && (target == null || target.equals(node.path("id").textValue()))) {
                if (selected != null) throw new IllegalArgumentException();
                selected = node;
            }
        }
        if (selected == null || !"TRANSFORM".equals(selected.path("type").textValue())) {
            throw new IllegalArgumentException();
        }
        return selected;
    }

    // Save checks ports but permits incomplete graphs. Check topology separately without requiring
    // connection credentials or preview sample data from unrelated operators.
    private void validatePatch(JsonNode graph, String filterId) {
        definitions.normalizeAndValidateForSave(graph.toString());
        var operators = new HashMap<String, String>();
        var sources = new HashSet<String>();
        var sinks = new HashSet<String>();
        for (var node : graph.path("nodes")) {
            String id = text(node, "id");
            operators.put(id, text(node, "operator"));
            switch (text(node, "type")) {
                case "SOURCE" -> sources.add(id);
                case "SINK" -> sinks.add(id);
                case "TRANSFORM" -> { }
                default -> throw new IllegalArgumentException();
            }
        }
        var edges = new ArrayList<RuntimeEdgeDescriptor>();
        var destinations = new HashMap<String, String>();
        for (var edge : graph.path("edges")) {
            var descriptor = new RuntimeEdgeDescriptor(text(edge, "id"), text(edge, "sourceNodeId"),
                    text(edge, "sourcePortId"), text(edge, "targetNodeId"), text(edge, "targetPortId"));
            edges.add(descriptor);
            if (descriptor.sourceNodeId().equals(filterId)) {
                String target = descriptor.targetNodeId();
                if (!sinks.contains(target) || destinations.put(descriptor.sourcePortId(), operators.get(target)) != null) {
                    throw new IllegalArgumentException();
                }
            }
        }
        if (!destinations.equals(Map.of(MATCHED_PORT, "MYSQL_SINK", REJECTED_PORT, "KAFKA_SINK"))) {
            throw new IllegalArgumentException();
        }
        RuntimePipelineValidationSupport.ensureAcyclic(operators.keySet(), edges);
        RuntimePipelineValidationSupport.ensureExecutablePaths(sources, sinks, operators.keySet(), edges);
        RuntimePipelineValidationSupport.ensureNoOutgoingEdgesFromSinks(sinks, edges);
    }

    private static String text(JsonNode node, String key) {
        String value = node.path(key).textValue();
        if (value == null || value.isBlank()) throw new IllegalArgumentException();
        return value;
    }

    /** Always build a fresh isolated graph. No saved configuration or user samples reach Core. */
    public JsonNode preview(String expression) {
        PipelinePlan.condition(expression);
        ObjectNode graph = JsonNodeFactory.instance.objectNode();
        ArrayNode nodes = graph.putArray("nodes");
        var source = node(nodes, "source-1", "SOURCE", "KAFKA_SOURCE", "Kafka Source", 48, 160);
        var samples = source.put("format", "JSON").putArray("sampleData");
        for (int amount : new int[]{99, 100, 120, 200, 360}) {
            samples.add(JsonNodeFactory.instance.objectNode().put("amount", amount).toString());
        }
        node(nodes, "filter-1", "TRANSFORM", "FILTER", "Filter", 355, 160)
                .put("condition", expression).put("onError", "REJECT");
        node(nodes, "mysql-1", "SINK", "MYSQL_SINK", "MySQL Sink", 668, 55);
        node(nodes, "kafka-1", "SINK", "KAFKA_SINK", "Kafka Sink", 668, 278).put("format", "JSON");
        ArrayNode edges = graph.putArray("edges");
        edge(edges, "source-1", RECORDS_PORT, "filter-1");
        edge(edges, "filter-1", MATCHED_PORT, "mysql-1");
        edge(edges, "filter-1", REJECTED_PORT, "kafka-1");
        definitions.normalizeAndValidateForPreview(graph.toString());
        return graph;
    }

    private static ObjectNode node(ArrayNode nodes, String id, String type, String operator, String name, int x, int y) {
        var node = nodes.addObject().put("id", id).put("type", type).put("operator", operator).put("name", name);
        node.putObject("ui").put("x", x).put("y", y);
        return node.putObject("config");
    }

    private static void edge(ArrayNode edges, String source, String port, String target) {
        edges.addObject().put("id", "edge-" + port).put("sourceNodeId", source).put("sourcePortId", port)
                .put("targetNodeId", target).put("targetPortId", RECORDS_PORT);
    }
}
