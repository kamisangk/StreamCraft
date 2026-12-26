package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Locale;

public record RedisConfig(String host, int port, String username, String password, int database,
                          int timeoutMs, DataType dataType, String valueField) implements Serializable {

    public enum DataType { STRING, HASH }

    static RedisConfig parse(JsonNode config) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("Redis config must be an object.");
        }
        if (!"SINGLE".equalsIgnoreCase(text(config, "mode", "SINGLE"))) {
            throw new IllegalArgumentException("Redis mode must be SINGLE.");
        }
        String host = text(config, "host", "");
        if (host.isBlank() || host.contains("/") || host.contains("@") || host.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("Redis host must be a hostname or IP address.");
        }
        String username = text(config, "username", "");
        String password = text(config, "password", "");
        if (!username.isEmpty() && password.isEmpty()) {
            throw new IllegalArgumentException("Redis password is required with username.");
        }
        DataType type;
        try {
            type = DataType.valueOf(text(config, "dataType", "STRING").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Redis dataType must be STRING or HASH.");
        }
        String field = text(config, "valueField", "value");
        if (field.isBlank() || field.startsWith(".") || field.endsWith(".") || field.contains("..")) {
            throw new IllegalArgumentException("Redis valueField must be a non-empty field path.");
        }
        return new RedisConfig(host, integer(config, "port", 6379, 1, 65535), username, password,
                integer(config, "database", 0, 0, Integer.MAX_VALUE),
                integer(config, "timeoutMs", 5000, 1, Integer.MAX_VALUE), type, field);
    }

    static String text(JsonNode config, String name, String fallback) {
        if (!config.hasNonNull(name)) {
            return fallback;
        }
        JsonNode value = config.path(name);
        if (!value.isTextual()) {
            throw new IllegalArgumentException("Redis " + name + " must be a string.");
        }
        return name.equals("password") ? value.textValue() : value.textValue().strip();
    }

    static int integer(JsonNode config, String name, int fallback, int min, int max) {
        if (!config.hasNonNull(name)) {
            return fallback;
        }
        JsonNode value = config.path(name);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < min || value.intValue() > max) {
            throw new IllegalArgumentException("Redis " + name + " must be an integer from " + min + " to " + max + ".");
        }
        return value.intValue();
    }

    @Override
    public String toString() {
        return "RedisConfig[redacted]";
    }
}
