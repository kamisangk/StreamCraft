package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public record StringProcessConfig(
        String sourceField, String targetField, Operation operation, int start, int length,
        String pad, List<String> fields, String separator) implements Serializable {

    private static final int MAX_PAD_LENGTH = 1_000_000;

    public enum Operation { TRIM, UPPER, LOWER, SUBSTRING, LPAD, RPAD, CONCAT }

    public static StringProcessConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        String source = TextTransformConfig.field(config.path("sourceField"), "sourceField");
        String target = TextTransformConfig.field(config.path("targetField"), "targetField");
        Operation operation;
        try {
            operation = Operation.valueOf(config.path("operation").asText("").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("operation must be TRIM, UPPER, LOWER, SUBSTRING, LPAD, RPAD or CONCAT");
        }
        int start = 0;
        int length = 0;
        String pad = "";
        List<String> fields = new ArrayList<>();
        String separator = "";
        switch (operation) {
            case SUBSTRING -> {
                start = nonNegativeInt(config, "start");
                length = nonNegativeInt(config, "length");
            }
            case LPAD, RPAD -> {
                length = nonNegativeInt(config, "length");
                if (length > MAX_PAD_LENGTH) {
                    throw new IllegalArgumentException("length for padding must not exceed " + MAX_PAD_LENGTH);
                }
                pad = config.path("pad").textValue();
                if (pad == null || pad.isEmpty()) {
                    throw new IllegalArgumentException("pad must be a non-empty string");
                }
            }
            case CONCAT -> {
                JsonNode names = config.path("fields");
                if (!names.isArray() || names.isEmpty()) {
                    throw new IllegalArgumentException("fields must be a non-empty array for CONCAT");
                }
                for (int i = 0; i < names.size(); i++) {
                    fields.add(TextTransformConfig.field(names.get(i), "fields[" + i + "]"));
                }
                if (config.has("separator") && !config.get("separator").isTextual()) {
                    throw new IllegalArgumentException("separator must be a string");
                }
                separator = config.path("separator").asText("");
            }
        }
        return new StringProcessConfig(source, target, operation, start, length, pad, List.copyOf(fields), separator);
    }

    private static int nonNegativeInt(JsonNode config, String key) {
        JsonNode value = config.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) {
            throw new IllegalArgumentException(key + " must be a non-negative 32-bit integer");
        }
        return value.intValue();
    }
}
