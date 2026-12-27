package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Locale;

public record GrokConfig(
        String inputField, String outputField, String pattern,
        OnMismatch onMismatch, boolean ignoreMissingField) implements Serializable {

    public enum OnMismatch { SKIP, FAIL }

    public static GrokConfig parse(JsonNode config) {
        TextTransformConfig.requireObject(config);
        OnMismatch onMismatch;
        try {
            onMismatch = OnMismatch.valueOf(config.path("onMismatch").asText("SKIP").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("onMismatch must be SKIP or FAIL");
        }
        return new GrokConfig(config.path("inputField").asText("_streamcraft_message"),
                config.path("outputField").asText(), config.path("pattern").asText(), onMismatch,
                TransformBooleanOptions.read(config, "ignoreMissingField", true));
    }
}
