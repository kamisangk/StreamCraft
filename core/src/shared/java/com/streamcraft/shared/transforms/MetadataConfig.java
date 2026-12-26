package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public record MetadataConfig(List<Mapping> mappings, MissingFieldPolicy onMissingField) implements Serializable {

    public enum Source { ID, TIMESTAMP, HEADER }

    public enum MissingFieldPolicy { SET_NULL, SKIP, FAIL }

    public record Mapping(Source source, String headerKey, String targetField) implements Serializable {
    }

    public static MetadataConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        JsonNode rows = config.path("mappings");
        if (!rows.isArray() || rows.isEmpty()) {
            throw new IllegalArgumentException("METADATA mappings must be a non-empty array.");
        }
        List<Mapping> mappings = new ArrayList<>();
        Set<String> targets = new HashSet<>();
        for (JsonNode row : rows) {
            String path = "METADATA mappings[" + mappings.size() + "]";
            Source source;
            try {
                source = Source.valueOf(row.path("source").asText("").strip().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException invalidSource) {
                throw new IllegalArgumentException(path + ".source must be ID, TIMESTAMP or HEADER.");
            }
            String headerKey = null;
            if (source == Source.HEADER) {
                headerKey = row.path("headerKey").textValue();
                if (headerKey == null || headerKey.isBlank()) {
                    throw new IllegalArgumentException(path + ".headerKey must be a non-blank string for HEADER.");
                }
            }
            String target = TextTransformConfig.field(row.path("targetField"), path + ".targetField");
            if (!targets.add(target)) {
                throw new IllegalArgumentException(path + ".targetField must be unique.");
            }
            mappings.add(new Mapping(source, headerKey, target));
        }

        String policy = config.path("onMissingField").asText("SET_NULL").strip().toUpperCase(Locale.ROOT);
        try {
            return new MetadataConfig(List.copyOf(mappings), MissingFieldPolicy.valueOf(policy));
        } catch (IllegalArgumentException invalidPolicy) {
            throw new IllegalArgumentException("METADATA onMissingField must be SET_NULL, SKIP or FAIL.");
        }
    }
}
