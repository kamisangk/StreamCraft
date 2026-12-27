package com.streamcraft.shared.jdbc;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

public record JdbcOptions(
        int connectionTimeoutMs,
        int queryTimeoutSeconds,
        Map<String, String> connectionProperties,
        int maxRetries,
        int retryBackoffMillis) implements Serializable {

    public static final JdbcOptions DEFAULT = new JdbcOptions(10_000, 0, Map.of(), 0, 500);
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> CREDENTIAL_KEYS = Set.of("user", "username", "password");

    public JdbcOptions {
        connectionProperties = Map.copyOf(connectionProperties);
    }

    static JdbcOptions parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        Map<String, String> properties = new LinkedHashMap<>();
        object(config, "connectionProperties", error).fields().forEachRemaining(entry -> {
            String key = entry.getKey();
            JsonNode value = entry.getValue();
            if (key.isBlank() || !key.equals(key.trim()) || CREDENTIAL_KEYS.contains(key.toLowerCase(Locale.ROOT))
                    || !(value.isTextual() || value.isNumber() || value.isBoolean())) {
                throw error.apply("connectionProperties requires nonblank, non-credential names and scalar values.");
            }
            properties.put(key, value.asText());
        });
        return new JdbcOptions(
                number(config, "connectionTimeoutMs", DEFAULT.connectionTimeoutMs, error),
                number(config, "queryTimeoutSeconds", DEFAULT.queryTimeoutSeconds, error),
                properties,
                number(config, "maxRetries", DEFAULT.maxRetries, error),
                number(config, "retryBackoffMillis", DEFAULT.retryBackoffMillis, error));
    }

    static int number(JsonNode config, String key, int fallback, Function<String, IllegalArgumentException> error) {
        if (!config.hasNonNull(key)) {
            return fallback;
        }
        JsonNode value = config.get(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 0) {
            throw error.apply(key + " must be a non-negative integer.");
        }
        return value.intValue();
    }

    static JsonNode object(JsonNode config, String key, Function<String, IllegalArgumentException> error) {
        if (!config.hasNonNull(key)) {
            return JSON.createObjectNode();
        }
        JsonNode value = config.get(key);
        if (value.isTextual()) {
            if (value.asText().isBlank()) {
                return JSON.createObjectNode();
            }
            try {
                value = JSON.readTree(value.asText());
            } catch (IOException invalid) {
                throw error.apply(key + " must be a JSON object.");
            }
        }
        if (!value.isObject()) {
            throw error.apply(key + " must be a JSON object.");
        }
        return value;
    }
}
