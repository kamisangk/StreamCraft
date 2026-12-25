package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public record FieldMapperConfig(
        List<Mapping> mappings,
        boolean keepUnmappedFields,
        MissingFieldPolicy onMissingField) implements Serializable {

    public enum MissingFieldPolicy { SET_NULL, SKIP, FAIL }

    public record Mapping(String source, String target) implements Serializable {
    }

    public static FieldMapperConfig parse(JsonNode config) {
        if (config == null || !config.path("mappings").isArray() || config.path("mappings").isEmpty()) {
            throw new IllegalArgumentException("FIELD_MAPPER mappings must be a non-empty array.");
        }
        List<Mapping> mappings = new ArrayList<>();
        Set<String> targets = new HashSet<>();
        for (JsonNode row : config.path("mappings")) {
            String source = field(row, "source", mappings.size());
            String target = field(row, "target", mappings.size());
            if (!targets.add(target)) {
                throw new IllegalArgumentException("FIELD_MAPPER mappings must have unique targets.");
            }
            mappings.add(new Mapping(source, target));
        }

        if (config.hasNonNull("keepUnmappedFields") && !config.get("keepUnmappedFields").isBoolean()) {
            throw new IllegalArgumentException("FIELD_MAPPER keepUnmappedFields must be a boolean.");
        }
        String policy = config.path("onMissingField").asText("SET_NULL").strip().toUpperCase(Locale.ROOT);
        try {
            return new FieldMapperConfig(List.copyOf(mappings), config.path("keepUnmappedFields").asBoolean(false),
                    MissingFieldPolicy.valueOf(policy));
        } catch (IllegalArgumentException invalidPolicy) {
            throw new IllegalArgumentException("FIELD_MAPPER onMissingField must be SET_NULL, SKIP or FAIL.");
        }
    }

    private static String field(JsonNode row, String key, int index) {
        String value = row.path(key).isTextual() ? row.path(key).asText().strip() : "";
        if (value.isEmpty() || value.startsWith(".") || value.endsWith(".") || value.contains("..")) {
            throw new IllegalArgumentException("FIELD_MAPPER mappings[" + index + "]." + key
                    + " must be a non-empty field path.");
        }
        return value;
    }
}
