package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

public record RenameConfig(Map<String, String> mapping, boolean ignoreMissingField, boolean overwrite)
        implements Serializable {
    public static RenameConfig parse(JsonNode config) {
        Map<String, String> mapping = new LinkedHashMap<>();
        config.path("mapping").fields().forEachRemaining(entry -> mapping.put(entry.getKey(), entry.getValue().asText()));
        return new RenameConfig(mapping, TransformBooleanOptions.read(config, "ignoreMissingField", true),
                TransformBooleanOptions.read(config, "overwrite", true));
    }
}
