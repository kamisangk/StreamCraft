package com.streamcraft.shared.http;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public record HttpRequestConfig(
        String url,
        String method,
        Map<String, String> headers,
        Map<String, String> queryParams,
        int connectTimeoutMillis,
        int requestTimeoutMillis,
        int requestIntervalMillis,
        int maxRetries,
        int retryBackoffMillis,
        Set<Integer> retryStatusCodes,
        int maxResponseBytes) implements Serializable {

    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    static HttpRequestConfig parse(JsonNode config, String defaultMethod, Set<String> methods) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("HTTP config must be an object.");
        }
        String url = required(config, "url");
        try {
            URI uri = URI.create(url);
            if (uri.getRawUserInfo() != null || uri.getRawFragment() != null || uri.getPort() > 65535) {
                throw new IllegalArgumentException();
            }
            HttpRequest.newBuilder(uri);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("HTTP url must be an absolute HTTP(S) URL without credentials or fragment.");
        }
        String method = text(config, "method", defaultMethod).toUpperCase(Locale.ROOT);
        if (!methods.contains(method)) {
            throw new IllegalArgumentException("Unsupported HTTP method.");
        }
        Map<String, String> headers = parameters(config, "headers");
        String auth = text(config, "authType", "NONE").toUpperCase(Locale.ROOT);
        if (!auth.equals("NONE") && headers.keySet().stream().anyMatch("Authorization"::equalsIgnoreCase)) {
            throw new IllegalArgumentException("HTTP authType conflicts with the Authorization header.");
        }
        switch (auth) {
            case "NONE" -> { }
            case "BASIC" -> {
                String username = required(config, "username");
                if (username.contains(":")) {
                    throw new IllegalArgumentException("HTTP username cannot contain a colon.");
                }
                if (!config.path("password").isTextual() || config.path("password").asText().isEmpty()) {
                    throw new IllegalArgumentException("HTTP password is required for BASIC.");
                }
                String credentials = username + ":" + config.get("password").asText();
                headers.put("Authorization", "Basic " + Base64.getEncoder()
                        .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
            }
            case "BEARER" -> headers.put("Authorization", "Bearer " + required(config, "bearerToken"));
            default -> throw new IllegalArgumentException("HTTP authType must be NONE, BASIC or BEARER.");
        }
        try {
            headers.forEach(HttpRequest.newBuilder()::header);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("HTTP headers contain an invalid or restricted name or value.");
        }
        return new HttpRequestConfig(url, method, Collections.unmodifiableMap(headers),
                Collections.unmodifiableMap(parameters(config, "queryParams")),
                number(config, "connectTimeoutMillis", 10000, 1), number(config, "requestTimeoutMillis", 30000, 1),
                number(config, "requestIntervalMillis", 0, 0), number(config, "maxRetries", 2, 0, 10),
                number(config, "retryBackoffMillis", 500, 0), retryStatusCodes(config),
                number(config, "maxResponseBytes", 0, 0));
    }

    private static Set<Integer> retryStatusCodes(JsonNode config) {
        JsonNode values = json(config, "retryStatusCodes");
        if (values == null) {
            return null;
        }
        if (!values.isArray()) {
            throw new IllegalArgumentException("HTTP retryStatusCodes must be a JSON array.");
        }
        Set<Integer> codes = new HashSet<>();
        for (JsonNode value : values) {
            if (!value.isIntegralNumber() || !value.canConvertToInt()
                    || value.intValue() < 400 || value.intValue() > 599) {
                throw new IllegalArgumentException("HTTP retryStatusCodes requires integers from 400 to 599.");
            }
            codes.add(value.intValue());
        }
        return Set.copyOf(codes);
    }

    public boolean isRetryable(int status) {
        // An explicit empty list disables status retries, unlike an omitted configuration.
        return retryStatusCodes == null ? status == 429 || status / 100 == 5 : retryStatusCodes.contains(status);
    }

    private static Map<String, String> parameters(JsonNode config, String key) {
        Map<String, String> result = new LinkedHashMap<>();
        JsonNode values = json(config, key);
        if (values == null) {
            return result;
        }
        if (!values.isObject()) {
            throw new IllegalArgumentException("HTTP " + key + " must be a JSON object.");
        }
        values.fields().forEachRemaining(entry -> {
            JsonNode value = entry.getValue();
            if (entry.getKey().isBlank() || !value.isValueNode() || value.isNull()) {
                throw new IllegalArgumentException("HTTP " + key + " requires nonblank names and scalar values.");
            }
            result.put(entry.getKey(), value.asText());
        });
        return result;
    }

    static JsonNode json(JsonNode config, String key) {
        if (!config.hasNonNull(key)) {
            return null;
        }
        JsonNode value = config.get(key);
        if (!value.isTextual()) {
            return value;
        }
        if (value.asText().isBlank()) {
            return null;
        }
        try {
            return JSON.readTree(value.asText());
        } catch (IOException invalid) {
            throw new IllegalArgumentException("HTTP " + key + " must contain valid JSON.");
        }
    }

    static String text(JsonNode config, String key, String fallback) {
        if (!config.hasNonNull(key)) {
            return fallback;
        }
        if (!config.get(key).isTextual()) {
            throw new IllegalArgumentException("HTTP " + key + " must be text.");
        }
        String value = config.get(key).asText().strip();
        return value.isEmpty() ? fallback : value;
    }

    private static String required(JsonNode config, String key) {
        String value = text(config, key, "");
        if (value.isEmpty()) {
            throw new IllegalArgumentException("HTTP " + key + " is required.");
        }
        return value;
    }

    static int number(JsonNode config, String key, int fallback, int minimum) {
        return number(config, key, fallback, minimum, Integer.MAX_VALUE);
    }

    static int number(JsonNode config, String key, int fallback, int minimum, int maximum) {
        if (!config.hasNonNull(key)) {
            return fallback;
        }
        JsonNode value = config.get(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < minimum
                || value.intValue() > maximum) {
            throw new IllegalArgumentException("HTTP " + key + " must be an integer from " + minimum + " to " + maximum + ".");
        }
        return value.intValue();
    }

    @Override
    public String toString() {
        return "HttpRequestConfig[method=" + method + "]";
    }
}
