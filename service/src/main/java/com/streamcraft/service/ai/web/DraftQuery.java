package com.streamcraft.service.ai.web;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;

record DraftQuery(String instruction, String conversationId, Long pipelineId, Long baseRevision,
                  Long clientRevision, Long draftRevision, String targetNodeId, JsonNode definition) {
    private static final JsonMapper JSON = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    record Preview(Long draftRevision, Long clientRevision) {}

    static <T> T read(HttpServletRequest request, Class<T> type) {
        int limit = type == Preview.class ? 1024 : 131072;
        try {
            byte[] body = request.getInputStream().readNBytes(limit + 1);
            return body.length > limit ? null : JSON.readValue(body, type);
        } catch (IOException invalid) {
            return null;
        }
    }

    boolean valid() {
        return instruction != null && !instruction.isBlank() && instruction.length() <= 1024
                && clientRevision != null && clientRevision >= 0
                && (pipelineId == null || pipelineId > 0)
                && (targetNodeId == null || targetNodeId.length() <= 128)
                && (conversationId == null || conversationId.length() == 36)
                && (definition == null || definition.isNull() || definition.isObject());
    }
}
