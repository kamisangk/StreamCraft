package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.util.Locale;

public record PutConfig(String field, String value, ValueType valueType, boolean overwrite) implements Serializable {
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    public enum ValueType { AUTO, STRING, NUMBER, BOOLEAN, JSON }

    public static PutConfig parse(JsonNode config) {
        if (config == null || !config.isObject()) throw new IllegalArgumentException("PUT config must be an object.");
        ValueType type;
        try {
            type = ValueType.valueOf(config.path("valueType").asText("AUTO").trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Unsupported PUT valueType.");
        }
        JsonNode value = config.path("value");
        String text = type == ValueType.JSON && value.isContainerNode() ? value.toString() : value.asText();
        var options = new PutConfig(config.path("field").asText(), text, type,
                TransformBooleanOptions.read(config, "overwrite", true));
        if (!text.contains("${")) options.convert(text);
        return options;
    }

    public Object convert(Object resolved) {
        if (resolved == null || valueType == ValueType.AUTO) return resolved;
        if (valueType == ValueType.STRING) return resolved.toString();
        Object parsed = resolved;
        if (resolved instanceof String text) {
            try {
                parsed = JSON.readValue(text, Object.class);
            } catch (IOException invalid) {
                throw new IllegalArgumentException("Invalid PUT value for " + valueType);
            }
        }
        if (valueType == ValueType.NUMBER && !(parsed instanceof Number)
                || valueType == ValueType.BOOLEAN && !(parsed instanceof Boolean)
                || parsed instanceof Double d && !Double.isFinite(d)) {
            throw new IllegalArgumentException("Invalid PUT value for " + valueType);
        }
        return parsed;
    }
}
