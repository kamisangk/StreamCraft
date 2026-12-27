package com.streamcraft.service.pipeline.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.shared.validation.PipelineNodeConfigValidationSupport;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class PipelineDefinitionValidator {

    private static final String SOURCE_TYPE = RuntimePipelineValidationSupport.SOURCE_TYPE;
    private static final String TRANSFORM_TYPE = RuntimePipelineValidationSupport.TRANSFORM_TYPE;
    private static final String SINK_TYPE = RuntimePipelineValidationSupport.SINK_TYPE;

    private final ObjectMapper objectMapper;
    private final UiMessageService messages;

    @Autowired
    public PipelineDefinitionValidator(ObjectMapper objectMapper, UiMessageService messages) {
        this.objectMapper = objectMapper;
        this.messages = messages == null ? UiMessageService.englishFallback() : messages;
    }

    public PipelineDefinitionValidator(ObjectMapper objectMapper) {
        this(objectMapper, UiMessageService.englishFallback());
    }

    public void validateForSave(String definitionJson) {
        JsonNode root = parse(definitionJson);
        ArrayNode nodes = requiredArray(root, "nodes");
        ArrayNode edges = requiredArray(root, "edges");
        Map<String, JsonNode> nodeById = indexNodes(nodes);
        validateSaveTransformConfigs(nodeById);
        List<RuntimePipelineValidationSupport.RuntimeEdgeDescriptor> runtimeEdges = toRuntimeEdges(edges);
        Map<String, RuntimePipelineValidationSupport.RuntimeNodeDescriptor> runtimeNodeById = toRuntimeNodes(nodeById);
        validateEdges(runtimeEdges, nodeById.keySet(), runtimeNodeById);
        RuntimePipelineValidationSupport.ensureRequiredInputPorts(runtimeNodeById, runtimeEdges);
    }

    /** Returns whether this run requires an exclusive Kafka submission claim. */
    public boolean validateForRun(String definitionJson) {
        return validateExecution(parse(definitionJson), false);
    }

    public void validateForPreview(String definitionJson) {
        validateExecution(parse(definitionJson), true);
    }

    private boolean validateExecution(JsonNode root, boolean preview) {
        ArrayNode nodes = requiredArray(root, "nodes");
        ArrayNode edges = requiredArray(root, "edges");
        String missingEndpoints = preview
                ? "pipeline.validation.sourceSink.preview" : "pipeline.validation.sourceSink.execution";
        if (nodes.isEmpty()) {
            throw fail(missingEndpoints);
        }

        Map<String, JsonNode> nodeById = indexNodes(nodes);
        var runtimeEdges = toRuntimeEdges(edges);
        var runtimeNodeById = toRuntimeNodes(nodeById);
        Set<String> sourceNodeIds = new HashSet<>();
        Set<String> sinkNodeIds = new HashSet<>();
        boolean requiresClaim = false;
        for (var node : runtimeNodeById.values()) {
            validateRuntimeNode(node, node.config());
            if (SOURCE_TYPE.equals(node.type())) {
                sourceNodeIds.add(node.id());
                validateSource(node, preview);
            } else if (SINK_TYPE.equals(node.type())) {
                sinkNodeIds.add(node.id());
                validateSink(node, preview);
                if (!preview && "KAFKA_SINK".equals(node.operator())
                        && "EXACTLY_ONCE".equalsIgnoreCase(node.config().path("deliveryGuarantee").asText())) {
                    requiresClaim = true;
                }
            }
        }
        if (sourceNodeIds.isEmpty() || sinkNodeIds.isEmpty()) {
            throw fail(missingEndpoints);
        }
        validateEdges(runtimeEdges, nodeById.keySet(), runtimeNodeById);
        RuntimePipelineValidationSupport.ensureRequiredInputPorts(runtimeNodeById, runtimeEdges);
        RuntimePipelineValidationSupport.ensureAcyclic(nodeById.keySet(), runtimeEdges);
        RuntimePipelineValidationSupport.ensureExecutablePaths(
                sourceNodeIds, sinkNodeIds, nodeById.keySet(), runtimeEdges);
        RuntimePipelineValidationSupport.ensureNoOutgoingEdgesFromSinks(sinkNodeIds, runtimeEdges);
        if (requiresClaim && root.path("pipelineId").asText("").isBlank()) {
            throw fail("pipeline.validation.pipelineId.required");
        }
        return requiresClaim;
    }

    private JsonNode parse(String definitionJson) {
        try {
            return objectMapper.readTree(definitionJson);
        } catch (IOException ex) {
            throw fail("pipeline.validation.definition.invalidJson", ex);
        }
    }

    private ArrayNode requiredArray(JsonNode node, String fieldName) {
        JsonNode value = node.path(fieldName);
        if (!(value instanceof ArrayNode arrayNode)) {
            throw fail("pipeline.validation.definition.missingArray", fieldName);
        }
        return arrayNode;
    }

    private String requiredText(JsonNode node, String fieldName) {
        String value = node.path(fieldName).asText(null);
        if (value == null || value.isBlank()) {
            throw fail("pipeline.validation.definition.missingField", fieldName);
        }
        return value;
    }

    private void validateRuntimeNode(RuntimePipelineValidationSupport.RuntimeNodeDescriptor node, JsonNode config) {
        RuntimePipelineValidationSupport.validateRuntimeNode(
                node, RuntimePipelineValidationSupport.supportedTransformOperators());
        validateRuntimeTransformConfig(node.operator(), config);
    }

    private Map<String, JsonNode> indexNodes(ArrayNode nodes) {
        Map<String, JsonNode> nodeById = new HashMap<>();
        for (JsonNode node : nodes) {
            String nodeId = requiredText(node, "id");
            if (nodeById.putIfAbsent(nodeId, node) != null) {
                throw fail("pipeline.validation.definition.duplicateNode", nodeId);
            }
        }
        return nodeById;
    }

    private Map<String, RuntimePipelineValidationSupport.RuntimeNodeDescriptor> toRuntimeNodes(
            Map<String, JsonNode> nodeById) {
        Map<String, RuntimePipelineValidationSupport.RuntimeNodeDescriptor> runtimeNodeById = new HashMap<>();
        for (Map.Entry<String, JsonNode> entry : nodeById.entrySet()) {
            String nodeId = entry.getKey();
            JsonNode node = entry.getValue();
            runtimeNodeById.put(
                    nodeId,
                    new RuntimePipelineValidationSupport.RuntimeNodeDescriptor(
                            nodeId,
                            requiredText(node, "type"),
                            requiredText(node, "operator"),
                            node.path("config")));
        }
        return runtimeNodeById;
    }

    private void validateRuntimeTransformConfig(String operator, JsonNode config) {
        PipelineNodeConfigValidationSupport.validateTransformConfig(
                operator,
                config,
                error -> fail(error.messageKey(), error.args()));
    }

    private void validateSaveTransformConfigs(Map<String, JsonNode> nodeById) {
        for (JsonNode node : nodeById.values()) {
            if (TRANSFORM_TYPE.equals(node.path("type").asText(null))) {
                String operator = node.path("operator").asText(null);
                JsonNode config = node.path("config");
                if (("FILTER".equals(operator) && config.has("onError"))
                        || ("GROK".equals(operator) && (config.has("onMismatch") || config.has("ignoreMissingField")))
                        || ("CAST".equals(operator) && (config.has("onError") || config.has("dateFormat")))
                        || ("DESERIALIZE".equals(operator) && config.has("onError"))
                        || ("SERIALIZE".equals(operator) && (config.has("ignoreNullFields") || config.has("dateFormat")))
                        || "PUT".equals(operator)
                        || "RENAME".equals(operator)
                        || "AGGREGATE".equals(operator)
                        || "DEDUPLICATE".equals(operator)
                        || "LOOKUP_ENRICH".equals(operator)
                        || "LOOKUP_JOIN".equals(operator)
                        || "STREAM_JOIN".equals(operator)
                        || "FLATTEN".equals(operator)
                        || "EXPLODE".equals(operator)
                        || "DATA_QUALITY".equals(operator)
                        || "TIME_DERIVE".equals(operator)
                        || "METADATA".equals(operator)
                        || "FIELD_MAPPER".equals(operator)
                        || "JSON_PATH".equals(operator)
                        || "REGEX_EXTRACT".equals(operator)
                        || "REGEX_REPLACE".equals(operator)
                        || "STRING_PROCESS".equals(operator)
                        || "SPLIT".equals(operator)
                        || "FILL_NULL".equals(operator)
                        || "REDIS_LOOKUP".equals(operator)
                        || "SQL_TRANSFORM".equals(operator)
                        || "JDBC_LOOKUP".equals(operator)
                        || "MASK_HASH".equals(operator)
                        || "CASE_WHEN".equals(operator)
                        || "ROUTE".equals(operator)) {
                    validateRuntimeTransformConfig(operator, config);
                }
            }
        }
    }

    private void validateSource(
            RuntimePipelineValidationSupport.RuntimeNodeDescriptor runtimeNode,
            boolean preview) {
        if (preview) {
            PipelineNodeConfigValidationSupport.validatePreviewSource(
                    runtimeNode.config(), objectMapper, this::toValidationException);
            return;
        }
        PipelineNodeConfigValidationSupport.validateSourceConfig(
                runtimeNode.operator(), runtimeNode.config(), this::toValidationException);
    }

    private void validateSink(
            RuntimePipelineValidationSupport.RuntimeNodeDescriptor runtimeNode,
            boolean preview) {
        if (preview) {
            PipelineNodeConfigValidationSupport.validatePreviewSink(
                    runtimeNode.operator(), runtimeNode.config(), this::toValidationException);
            return;
        }
        PipelineNodeConfigValidationSupport.validateSinkConfig(
                runtimeNode.operator(), runtimeNode.config(), this::toValidationException);
    }

    private IllegalArgumentException toValidationException(
            PipelineNodeConfigValidationSupport.ValidationError error) {
        if (error.cause() == null) {
            return fail(error.messageKey(), error.args());
        }
        return fail(error.messageKey(), error.cause(), error.args());
    }

    private IllegalArgumentException fail(String key, Object... args) {
        return new IllegalArgumentException(messages.get(key, args));
    }

    private IllegalArgumentException fail(String key, Throwable cause, Object... args) {
        return new IllegalArgumentException(messages.get(key, args), cause);
    }

    private void validateEdges(
            List<RuntimePipelineValidationSupport.RuntimeEdgeDescriptor> edges,
            Set<String> nodeIds,
            Map<String, RuntimePipelineValidationSupport.RuntimeNodeDescriptor> runtimeNodeById) {
        for (RuntimePipelineValidationSupport.RuntimeEdgeDescriptor edge : edges) {
            RuntimePipelineValidationSupport.validateEdgeEndpoints(edge, nodeIds);
            RuntimePipelineValidationSupport.validateRuntimePorts(
                    edge, runtimeNodeById.get(edge.sourceNodeId()), runtimeNodeById.get(edge.targetNodeId()));
        }
    }

    private List<RuntimePipelineValidationSupport.RuntimeEdgeDescriptor> toRuntimeEdges(ArrayNode edges) {
        List<RuntimePipelineValidationSupport.RuntimeEdgeDescriptor> runtimeEdges = new ArrayList<>();
        for (JsonNode edge : edges) {
            runtimeEdges.add(new RuntimePipelineValidationSupport.RuntimeEdgeDescriptor(
                    edge.path("id").asText(null),
                    requiredText(edge, "sourceNodeId"),
                    requiredText(edge, "sourcePortId"),
                    requiredText(edge, "targetNodeId"),
                    requiredText(edge, "targetPortId")));
        }
        return runtimeEdges;
    }
}

