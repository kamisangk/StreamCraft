package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.regex.Pattern;

public record RegexReplaceConfig(
        String sourceField, String targetField, Pattern pattern, String replacement, boolean replaceAll)
        implements Serializable {

    public static RegexReplaceConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        String source = TextTransformConfig.field(config.path("sourceField"), "sourceField");
        String target = TextTransformConfig.field(config.path("targetField"), "targetField");
        Pattern pattern = TextTransformConfig.pattern(config);
        String replacement = config.path("replacement").textValue();
        if (replacement == null) {
            throw new IllegalArgumentException("replacement must be a string");
        }
        try {
            // An empty first alternative guarantees a match and preserves group numbers and names.
            Pattern.compile("|" + pattern.pattern()).matcher("").replaceFirst(replacement);
        } catch (IllegalArgumentException | IndexOutOfBoundsException ex) {
            throw new IllegalArgumentException("replacement contains an invalid escape or capture group reference");
        }
        return new RegexReplaceConfig(source, target, pattern, replacement,
                TransformBooleanOptions.read(config, "replaceAll", true));
    }
}

final class TransformBooleanOptions {

    private TransformBooleanOptions() {
    }

    static boolean read(JsonNode config, String key, boolean defaultValue) {
        JsonNode option = config.path(key);
        if (option.isMissingNode()) {
            return defaultValue;
        }
        if (!option.isBoolean()) {
            throw new IllegalArgumentException(key + " must be a boolean");
        }
        return option.booleanValue();
    }
}
