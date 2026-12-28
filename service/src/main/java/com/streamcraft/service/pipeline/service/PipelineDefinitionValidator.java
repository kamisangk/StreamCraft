package com.streamcraft.service.pipeline.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.shared.validation.PipelineNodeConfigValidationSupport;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport.RuntimeEdgeDescriptor;
import com.streamcraft.shared.validation.RuntimePipelineValidationSupport.RuntimeNodeDescriptor;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class PipelineDefinitionValidator {

    private enum Stage { SAVE, PREVIEW, RUN }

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
        validate(parse(definitionJson), Stage.SAVE);
    }

    /** Returns whether this run requires an exclusive Kafka submission claim. */
    public boolean validateForRun(String definitionJson) {
        return validate(parse(definitionJson), Stage.RUN);
    }

    public void validateForPreview(String definitionJson) {
        validate(parse(definitionJson), Stage.PREVIEW);
    }

    private boolean validate(JsonNode root, Stage stage) {
        ArrayNode nodes = requiredArray(root, "nodes");
        ArrayNode edges = requiredArray(root, "edges");
        if (nodes.isEmpty() && stage != Stage.SAVE) {
            throw missingEndpoints(stage);
        }
        Map<String, RuntimeNodeDescriptor> nodeById = indexNodes(nodes);
        if (stage != Stage.SAVE) {
            return validateExecution(root, stage, nodeById, toRuntimeEdges(edges));
        }
        for (var node : nodeById.values()) {
            if (RuntimePipelineValidationSupport.TRANSFORM_TYPE.equals(node.type()) && shouldValidateOnSave(node)) {
                validateTransform(node);
            }
        }
        validateEdges(toRuntimeEdges(edges), nodeById);
        return false;
    }

    private boolean validateExecution(JsonNode root, Stage stage, Map<String, RuntimeNodeDescriptor> nodeById,
            List<RuntimeEdgeDescriptor> runtimeEdges) {
        Set<String> sourceNodeIds = new HashSet<>();
        Set<String> sinkNodeIds = new HashSet<>();
        boolean requiresClaim = false;
        for (var node : nodeById.values()) {
            RuntimePipelineValidationSupport.validateRuntimeNode(
                    node, RuntimePipelineValidationSupport.supportedTransformOperators());
            switch (node.type()) {
                case RuntimePipelineValidationSupport.SOURCE_TYPE -> {
                    sourceNodeIds.add(node.id());
                    if (stage == Stage.PREVIEW) {
                        PipelineNodeConfigValidationSupport.validatePreviewSource(
                                node.config(), objectMapper, this::toValidationException);
                    } else {
                        PipelineNodeConfigValidationSupport.validateSourceConfig(
                                node.operator(), node.config(), this::toValidationException);
                    }
                }
                case RuntimePipelineValidationSupport.SINK_TYPE -> {
                    sinkNodeIds.add(node.id());
                    if (stage == Stage.PREVIEW) {
                        PipelineNodeConfigValidationSupport.validatePreviewSink(
                                node.operator(), node.config(), this::toValidationException);
                    } else {
                        PipelineNodeConfigValidationSupport.validateSinkConfig(
                                node.operator(), node.config(), this::toValidationException);
                        requiresClaim |= RuntimePipelineValidationSupport.KAFKA_SINK_OPERATOR.equals(node.operator())
                                && "EXACTLY_ONCE".equalsIgnoreCase(node.config().path("deliveryGuarantee").asText());
                    }
                }
                case RuntimePipelineValidationSupport.TRANSFORM_TYPE -> validateTransform(node);
            }
        }
        if (sourceNodeIds.isEmpty() || sinkNodeIds.isEmpty()) {
            throw missingEndpoints(stage);
        }
        validateEdges(runtimeEdges, nodeById);
        RuntimePipelineValidationSupport.ensureAcyclic(nodeById.keySet(), runtimeEdges);
        RuntimePipelineValidationSupport.ensureExecutablePaths(
                sourceNodeIds, sinkNodeIds, nodeById.keySet(), runtimeEdges);
        RuntimePipelineValidationSupport.ensureNoOutgoingEdgesFromSinks(sinkNodeIds, runtimeEdges);
        if (requiresClaim && root.path("pipelineId").asText("").isBlank()) {
            throw fail("pipeline.validation.pipelineId.required");
        }
        return requiresClaim;
    }

    private IllegalArgumentException missingEndpoints(Stage stage) {
        return fail(stage == Stage.PREVIEW
                ? "pipeline.validation.sourceSink.preview" : "pipeline.validation.sourceSink.execution");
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

    private Map<String, RuntimeNodeDescriptor> indexNodes(ArrayNode nodes) {
        Map<String, RuntimeNodeDescriptor> nodeById = new LinkedHashMap<>();
        for (JsonNode node : nodes) {
            String id = requiredText(node, "id");
            if (nodeById.containsKey(id)) {
                throw fail("pipeline.validation.definition.duplicateNode", id);
            }
            nodeById.put(id, new RuntimeNodeDescriptor(
                    id, requiredText(node, "type"), requiredText(node, "operator"), node.path("config")));
        }
        return nodeById;
    }

    // Legacy drafts may omit these settings until the operator is configured for execution.
    private static boolean shouldValidateOnSave(RuntimeNodeDescriptor node) {
        JsonNode config = node.config();
        return switch (node.operator()) {
            case "FILTER", "DESERIALIZE" -> config.has("onError");
            case "GROK" -> config.has("onMismatch") || config.has("ignoreMissingField");
            case "CAST" -> config.has("onError") || config.has("dateFormat");
            case "SERIALIZE" -> config.has("ignoreNullFields") || config.has("dateFormat");
            case "EVAL", "CUSTOM_CODE", "PRUNE" -> false;
            default -> RuntimePipelineValidationSupport.supportedTransformOperators().contains(node.operator());
        };
    }

    private void validateTransform(RuntimeNodeDescriptor node) {
        PipelineNodeConfigValidationSupport.validateTransformConfig(
                node.operator(), node.config(), this::toValidationException);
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

    private void validateEdges(List<RuntimeEdgeDescriptor> edges, Map<String, RuntimeNodeDescriptor> nodeById) {
        for (var edge : edges) {
            RuntimePipelineValidationSupport.validateEdgeEndpoints(edge, nodeById.keySet());
            RuntimePipelineValidationSupport.validateRuntimePorts(
                    edge, nodeById.get(edge.sourceNodeId()), nodeById.get(edge.targetNodeId()));
        }
        RuntimePipelineValidationSupport.ensureRequiredInputPorts(nodeById, edges);
    }

    private List<RuntimeEdgeDescriptor> toRuntimeEdges(ArrayNode edges) {
        List<RuntimeEdgeDescriptor> runtimeEdges = new ArrayList<>();
        for (JsonNode edge : edges) {
            runtimeEdges.add(new RuntimeEdgeDescriptor(
                    edge.path("id").asText(null),
                    requiredText(edge, "sourceNodeId"),
                    requiredText(edge, "sourcePortId"),
                    requiredText(edge, "targetNodeId"),
                    requiredText(edge, "targetPortId")));
        }
        return runtimeEdges;
    }
}

