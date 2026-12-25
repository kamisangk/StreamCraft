package com.streamcraft.shared.transforms;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

public record JdbcLookupConfig(
        String url,
        String driver,
        String username,
        String password,
        String tablePath,
        List<KeyMapping> keyMappings,
        List<Field> fields,
        JoinType joinType,
        boolean cacheEnabled,
        int cacheMaxSize,
        long cacheTtlMs,
        int timeoutMs,
        int maxRetries,
        OnError onError) implements Serializable {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    public record KeyMapping(String source, String column) implements Serializable {
    }

    public record Field(String column, String targetField) implements Serializable {
    }

    public enum JoinType { LEFT, INNER }

    public enum OnError { FAIL, KEEP_ORIGINAL }

    public static JdbcLookupConfig parse(JsonNode config) {
        if (config == null || !config.isObject()) {
            throw new IllegalArgumentException("JDBC_LOOKUP config must be an object.");
        }
        String url = text(config, "url").strip();
        if (!url.matches("jdbc:[A-Za-z0-9_+-]+:.+")) {
            throw new IllegalArgumentException("JDBC_LOOKUP url must be a JDBC URL.");
        }
        String tablePath = text(config, "tablePath").strip();
        for (String segment : tablePath.split("\\.", -1)) {
            requireIdentifier(segment, "tablePath");
        }

        List<KeyMapping> keys = new ArrayList<>();
        for (JsonNode row : mappings(config, "keyMappings")) {
            String path = "keyMappings[" + keys.size() + "]";
            keys.add(new KeyMapping(fieldPath(row, "source", path), column(row, path)));
        }
        List<Field> fields = new ArrayList<>();
        Set<String> targets = new HashSet<>();
        for (JsonNode row : mappings(config, "fields")) {
            String path = "fields[" + fields.size() + "]";
            String target = fieldPath(row, "targetField", path);
            if (!targets.add(target)) {
                throw new IllegalArgumentException("JDBC_LOOKUP " + path + ".targetField must be unique.");
            }
            fields.add(new Field(column(row, path), target));
        }

        if (config.hasNonNull("cacheEnabled") && !config.path("cacheEnabled").isBoolean()) {
            throw new IllegalArgumentException("JDBC_LOOKUP cacheEnabled must be a boolean.");
        }
        JoinType joinType;
        OnError onError;
        try {
            joinType = JoinType.valueOf(config.path("joinType").asText("LEFT").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("JDBC_LOOKUP joinType must be LEFT or INNER.");
        }
        try {
            onError = OnError.valueOf(config.path("onError").asText("FAIL").strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("JDBC_LOOKUP onError must be FAIL or KEEP_ORIGINAL.");
        }
        return new JdbcLookupConfig(url, text(config, "driver").strip(), text(config, "username").strip(),
                text(config, "password"), tablePath, List.copyOf(keys), List.copyOf(fields), joinType,
                config.path("cacheEnabled").asBoolean(true),
                (int) number(config, "cacheMaxSize", 1000, 1, Integer.MAX_VALUE),
                number(config, "cacheTtlMs", 60_000, 1, Long.MAX_VALUE),
                (int) number(config, "timeoutMs", 5000, 1, Integer.MAX_VALUE),
                (int) number(config, "maxRetries", 0, 0, Integer.MAX_VALUE), onError);
    }

    private static String text(JsonNode config, String name) {
        if (config.hasNonNull(name) && !config.path(name).isTextual()) {
            throw new IllegalArgumentException("JDBC_LOOKUP " + name + " must be a string.");
        }
        return config.path(name).asText("");
    }

    private static JsonNode mappings(JsonNode config, String name) {
        JsonNode rows = config.path(name);
        if (!rows.isArray() || rows.isEmpty()) {
            throw new IllegalArgumentException("JDBC_LOOKUP " + name + " must be a non-empty array.");
        }
        return rows;
    }

    private static String fieldPath(JsonNode row, String name, String path) {
        String value = row.path(name).isTextual() ? row.path(name).textValue().strip() : "";
        if (value.isEmpty() || value.startsWith(".") || value.endsWith(".") || value.contains("..")) {
            throw new IllegalArgumentException("JDBC_LOOKUP " + path + "." + name + " must be a non-empty field path.");
        }
        return value;
    }

    private static String column(JsonNode row, String path) {
        String column = row.path("column").isTextual() ? row.path("column").textValue().strip() : "";
        requireIdentifier(column, path + ".column");
        return column;
    }

    private static void requireIdentifier(String value, String path) {
        if (!IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException("JDBC_LOOKUP " + path + " must use simple SQL identifiers.");
        }
    }

    private static long number(JsonNode config, String name, long fallback, long min, long max) {
        if (!config.hasNonNull(name)) {
            return fallback;
        }
        JsonNode value = config.path(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()
                || value.longValue() < min || value.longValue() > max) {
            throw new IllegalArgumentException("JDBC_LOOKUP " + name
                    + " must be an integer from " + min + " to " + max + ".");
        }
        return value.longValue();
    }

    @Override
    public String toString() {
        return "JdbcLookupConfig[redacted]";
    }
}
