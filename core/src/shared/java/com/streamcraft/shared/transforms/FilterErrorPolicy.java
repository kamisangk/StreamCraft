package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Locale;

public enum FilterErrorPolicy {
    REJECT, SKIP, FAIL;

    public static FilterErrorPolicy parse(JsonNode config) {
        try {
            return valueOf(config.path("onError").asText("REJECT").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("FILTER onError must be REJECT, SKIP or FAIL.");
        }
    }
}
