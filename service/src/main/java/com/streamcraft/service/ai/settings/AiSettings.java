package com.streamcraft.service.ai.settings;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

public record AiSettings(long revision, boolean enabled, boolean draftsEnabled, boolean deploymentsEnabled,
                         boolean inspectionsEnabled, boolean modelEnabled, String baseUrl, String modelName,
                         @JsonIgnore String apiKey, int timeoutMs) {
    @JsonProperty("apiKeyConfigured")
    public boolean apiKeyConfigured() {
        return apiKey == null || !apiKey.isEmpty();
    }

    @JsonProperty("apiKeyUnreadable")
    public boolean apiKeyUnreadable() {
        return apiKey == null;
    }

    @Override
    public String toString() {
        return "AiSettings[revision=" + revision + "]";
    }
}
