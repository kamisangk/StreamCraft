package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public record SplitConfig(
        String sourceField, Pattern delimiter, String targetField, List<String> targetFields,
        int limit, boolean trim, boolean ignoreEmpty) implements Serializable {

    public static SplitConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        String source = TextTransformConfig.field(config.path("sourceField"), "sourceField");
        String delimiter = config.path("delimiter").textValue();
        if (delimiter == null || delimiter.isEmpty()) {
            throw new IllegalArgumentException("delimiter must be a non-empty string");
        }
        if (config.has("targetField") == config.has("targetFields")) {
            throw new IllegalArgumentException("specify exactly one of targetField or targetFields");
        }
        Pattern literal = Pattern.compile(delimiter, Pattern.LITERAL);
        int limit = config.hasNonNull("limit") ? TextTransformConfig.nonNegativeInt(config, "limit") : 0;
        boolean trim = TransformBooleanOptions.read(config, "trim", false);
        boolean ignoreEmpty = TransformBooleanOptions.read(config, "ignoreEmpty", false);
        if (config.has("targetField")) {
            String target = TextTransformConfig.field(config.path("targetField"), "targetField");
            return new SplitConfig(source, literal, target, List.of(), limit, trim, ignoreEmpty);
        }
        JsonNode names = config.path("targetFields");
        if (!names.isArray() || names.isEmpty()) {
            throw new IllegalArgumentException("targetFields must be a non-empty array");
        }
        Set<String> targets = new LinkedHashSet<>();
        for (int i = 0; i < names.size(); i++) {
            String path = "targetFields[" + i + "]";
            if (!targets.add(TextTransformConfig.field(names.get(i), path))) {
                throw new IllegalArgumentException(path + " must be unique");
            }
        }
        return new SplitConfig(source, literal, null, List.copyOf(targets), limit, trim, ignoreEmpty);
    }
}
