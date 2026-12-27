package com.streamcraft.shared.http;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Set;

public record HttpSinkConfig(
        HttpRequestConfig request,
        String bodyTemplate,
        String idempotencyKeyField,
        int batchSize,
        int flushIntervalMillis) implements Serializable {

    public static HttpSinkConfig parse(JsonNode config) {
        HttpRequestConfig request = HttpRequestConfig.parse(config, "POST", Set.of("POST", "PUT", "PATCH"));
        JsonNode template = HttpRequestConfig.json(config, "bodyTemplate");
        String key = HttpRequestConfig.text(config, "idempotencyKeyField", "");
        if (!key.isEmpty() && request.headers().keySet().stream().anyMatch("Idempotency-Key"::equalsIgnoreCase)) {
            throw new IllegalArgumentException("HTTP idempotencyKeyField conflicts with the Idempotency-Key header.");
        }
        int batchSize = HttpRequestConfig.number(config, "batchSize", 1, 1, 10000);
        if (batchSize > 1 && !key.isEmpty()) {
            throw new IllegalArgumentException("HTTP idempotencyKeyField requires batchSize 1.");
        }
        return new HttpSinkConfig(request, template == null ? null : template.toString(), key, batchSize,
                HttpRequestConfig.number(config, "flushIntervalMillis", 1000, 1));
    }

    @Override
    public String toString() {
        return "HttpSinkConfig[method=" + request.method() + "]";
    }
}
