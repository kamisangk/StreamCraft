package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Locale;

public enum TextFallbackPolicy {
    SKIP, SET_NULL, DEFAULT, FAIL;

    static TextFallbackPolicy parse(JsonNode config, String key) {
        TextFallbackPolicy policy;
        try {
            policy = valueOf(config.path(key).asText("SKIP").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(key + " must be SKIP, SET_NULL, DEFAULT or FAIL");
        }
        if ((policy == DEFAULT || config.hasNonNull("defaultValue")) && !config.path("defaultValue").isTextual()) {
            throw new IllegalArgumentException("defaultValue must be a string");
        }
        return policy;
    }
}
