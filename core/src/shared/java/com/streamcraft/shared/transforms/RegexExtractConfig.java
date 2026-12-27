package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

public record RegexExtractConfig(
        String sourceField, Pattern pattern, List<Mapping> mappings,
        TextFallbackPolicy onMismatch, String defaultValue) implements Serializable {

    public record Mapping(int group, String targetField) implements Serializable {
    }

    public static RegexExtractConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        String source = TextTransformConfig.field(config.path("sourceField"), "sourceField");
        Pattern pattern = TextTransformConfig.pattern(config);
        int groupCount = pattern.matcher("").groupCount();
        JsonNode mappings = config.path("mappings");
        if (!mappings.isArray() || mappings.isEmpty()) {
            throw new IllegalArgumentException("mappings must be a non-empty array");
        }
        List<Mapping> parsed = new ArrayList<>();
        Set<String> targets = new HashSet<>();
        for (int i = 0; i < mappings.size(); i++) {
            JsonNode entry = mappings.get(i);
            String path = "mappings[" + i + "]";
            JsonNode group = entry.path("group");
            if (!group.isIntegralNumber() || !group.canConvertToInt()
                    || group.intValue() < 0 || group.intValue() > groupCount) {
                throw new IllegalArgumentException(path + ".group must be an integer from 0 to " + groupCount);
            }
            String target = TextTransformConfig.field(entry.path("targetField"), path + ".targetField");
            if (!targets.add(target)) {
                throw new IllegalArgumentException(path + ".targetField must be unique");
            }
            parsed.add(new Mapping(group.intValue(), target));
        }
        return new RegexExtractConfig(source, pattern, List.copyOf(parsed),
                TextFallbackPolicy.parse(config, "onMismatch"), config.path("defaultValue").textValue());
    }
}

final class TextTransformConfig {

    private TextTransformConfig() {
    }

    static void requireObject(JsonNode config) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("config must be an object");
        }
    }

    static int nonNegativeInt(JsonNode config, String key) {
        JsonNode value = config.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) {
            throw new IllegalArgumentException(key + " must be a non-negative 32-bit integer");
        }
        return value.intValue();
    }

    static String field(JsonNode node, String path) {
        if (!node.isTextual() || node.textValue().isBlank()) {
            throw new IllegalArgumentException(path + " must be a non-blank field name");
        }
        String name = node.textValue().trim();
        if (name.startsWith(".") || name.endsWith(".") || name.contains("..")) {
            throw new IllegalArgumentException(path + " must have no empty path segments");
        }
        return name;
    }

    static Pattern pattern(JsonNode config) {
        JsonNode pattern = config.path("pattern");
        if (!pattern.isTextual() || pattern.textValue().isEmpty()) {
            throw new IllegalArgumentException("pattern must be a non-empty string");
        }
        try {
            return Pattern.compile(pattern.textValue());
        } catch (PatternSyntaxException ex) {
            throw new IllegalArgumentException("pattern is invalid at index " + ex.getIndex());
        }
    }
}
