package com.streamcraft.shared.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.net.URI;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** HTTP write settings shared by ClickHouse JSONEachRow and Doris Stream Load. */
public record WarehouseSinkConfig(String username, String password, int flushIntervalMillis,
                                  int connectTimeoutMillis, int requestTimeoutMillis, int maxRetries,
                                  List<String> fields, int maxBatchBytes, int retryBackoffMillis)
        implements Serializable {

    public static WarehouseSinkConfig parse(JsonNode config, String defaultUsername) {
        String username = text(config, "username", defaultUsername);
        if (username.isBlank() || username.contains(":")) {
            throw new IllegalArgumentException("username is required and cannot contain a colon.");
        }
        return new WarehouseSinkConfig(username, text(config, "password", ""),
                positive(config, "flushIntervalMillis", 5000),
                positive(config, "connectTimeoutMillis", 10000),
                positive(config, "requestTimeoutMillis", 30000),
                integer(config, "maxRetries", 3, 0, 10), fields(config),
                integer(config, "maxBatchBytes", 0, 0, Integer.MAX_VALUE),
                integer(config, "retryBackoffMillis", 100, 0, Integer.MAX_VALUE));
    }

    private static List<String> fields(JsonNode config) {
        if (!config.hasNonNull("fields")) return List.of();
        JsonNode fields = config.get("fields");
        if (!fields.isArray()) throw new IllegalArgumentException("fields must be an array of column names.");
        Set<String> names = new LinkedHashSet<>();
        for (JsonNode field : fields) {
            if (!field.isTextual() || field.textValue().isBlank() || !names.add(field.textValue().strip())) {
                throw new IllegalArgumentException("fields must contain unique, non-empty column names.");
            }
        }
        return List.copyOf(names);
    }

    public static boolean flag(JsonNode config, String field) {
        if (config.hasNonNull(field) && !config.get(field).isBoolean()) {
            throw new IllegalArgumentException(field + " must be a boolean.");
        }
        return config.path(field).asBoolean(false);
    }

    public static String endpoint(String value, String field) {
        String url = value.strip();
        if (url.isEmpty()) {
            throw new IllegalArgumentException(field + " is required.");
        }
        if (!url.contains("://")) {
            url = "http://" + url;
        }
        try {
            URI uri = URI.create(url);
            if ((!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme()))
                    || uri.getHost() == null || uri.getPort() == 0 || uri.getPort() > 65535
                    || uri.getRawAuthority().endsWith(":") || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null || uri.getRawFragment() != null
                    || !(uri.getRawPath().isEmpty() || uri.getRawPath().equals("/"))) {
                throw new IllegalArgumentException();
            }
            return uri.getScheme() + "://" + uri.getRawAuthority();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException(field + " must be an HTTP(S) host and optional port without credentials or path.");
        }
    }

    public static String identifier(JsonNode config, String field) {
        String value = text(config, field, "");
        if (!value.matches("[A-Za-z_][A-Za-z0-9_-]*")) {
            throw new IllegalArgumentException(field + " must be a valid unqualified identifier.");
        }
        return value;
    }

    public static String text(JsonNode config, String field, String fallback) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("Sink config must be an object.");
        }
        if (!config.hasNonNull(field)) {
            return fallback;
        }
        JsonNode value = config.get(field);
        if (!value.isTextual()) {
            throw new IllegalArgumentException(field + " must be a string.");
        }
        if (field.equals("password")) {
            return value.textValue();
        }
        return value.textValue().isBlank() ? fallback : value.textValue().strip();
    }

    public static int positive(JsonNode config, String field, int fallback) {
        return integer(config, field, fallback, 1, Integer.MAX_VALUE);
    }

    private static int integer(JsonNode config, String field, int fallback, int minimum, int maximum) {
        if (!config.hasNonNull(field)) {
            return fallback;
        }
        JsonNode value = config.get(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt()
                || value.intValue() < minimum || value.intValue() > maximum) {
            throw new IllegalArgumentException(field + " must be an integer from " + minimum + " to " + maximum + ".");
        }
        return value.intValue();
    }

    @Override
    public String toString() {
        return "WarehouseSinkConfig[redacted]";
    }
}
