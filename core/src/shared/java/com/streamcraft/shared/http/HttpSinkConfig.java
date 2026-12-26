package com.streamcraft.shared.http;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Set;

public record HttpSinkConfig(HttpRequestConfig request, String bodyTemplate, String idempotencyKeyField)
        implements Serializable {

    public static HttpSinkConfig parse(JsonNode config) {
        HttpRequestConfig request = HttpRequestConfig.parse(config, "POST", Set.of("POST", "PUT", "PATCH"));
        JsonNode template = HttpRequestConfig.json(config, "bodyTemplate");
        String key = HttpRequestConfig.text(config, "idempotencyKeyField", "");
        if (!key.isEmpty() && request.headers().keySet().stream().anyMatch("Idempotency-Key"::equalsIgnoreCase)) {
            throw new IllegalArgumentException("HTTP idempotencyKeyField conflicts with the Idempotency-Key header.");
        }
        return new HttpSinkConfig(request, template == null ? null : template.toString(), key);
    }

    @Override
    public String toString() {
        return "HttpSinkConfig[method=" + request.method() + "]";
    }
}
