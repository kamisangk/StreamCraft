package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import com.jayway.jsonpath.JsonPath;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public record JsonPathConfig(
        String sourceField,
        List<Mapping> mappings,
        boolean ignoreMissingPath) implements Serializable {

    public record Mapping(String path, String targetField) implements Serializable {
    }

    public static JsonPathConfig parse(JsonNode config) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("JSON_PATH config must be an object.");
        }
        String sourceField = requiredField(config.path("sourceField"), "sourceField");
        JsonNode rows = config.path("mappings");
        if (!rows.isArray() || rows.isEmpty()) {
            throw new IllegalArgumentException("JSON_PATH mappings must be a non-empty array.");
        }
        List<Mapping> mappings = new ArrayList<>();
        Set<String> targets = new HashSet<>();
        for (JsonNode row : rows) {
            String location = "mappings[" + mappings.size() + "]";
            String target = requiredField(row.path("targetField"), location + ".targetField");
            if (!targets.add(target)) {
                throw new IllegalArgumentException("JSON_PATH " + location + ".targetField must be unique.");
            }
            String path = row.path("path").asText("").strip();
            if (!path.startsWith("$")) {
                throw new IllegalArgumentException("JSON_PATH " + location + ".path must start with $.");
            }
            // Jayway accepts a trailing opening bracket by silently dropping it.
            if (path.endsWith("[")) {
                throw new IllegalArgumentException("JSON_PATH " + location + ".path has an unfinished selector.");
            }
            try {
                JsonPath.compile(path);
            } catch (RuntimeException invalidPath) {
                throw new IllegalArgumentException("JSON_PATH " + location + ".path is invalid.");
            }
            mappings.add(new Mapping(path, target));
        }
        if (config.hasNonNull("ignoreMissingPath") && !config.get("ignoreMissingPath").isBoolean()) {
            throw new IllegalArgumentException("JSON_PATH ignoreMissingPath must be a boolean.");
        }
        return new JsonPathConfig(sourceField, List.copyOf(mappings), config.path("ignoreMissingPath").asBoolean(true));
    }

    private static String requiredField(JsonNode node, String location) {
        String field = node.isTextual() ? node.asText().strip() : "";
        if (field.isEmpty() || field.startsWith(".") || field.endsWith(".") || field.contains("..")) {
            throw new IllegalArgumentException("JSON_PATH " + location + " must be a non-empty field path.");
        }
        return field;
    }
}
