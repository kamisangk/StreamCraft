package com.streamcraft.shared.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigInteger;
import java.util.regex.Pattern;

public final class PostgresqlConnectorConfig {
    public static final String DRIVER = "org.postgresql.Driver";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*");
    private static final Pattern URL = Pattern.compile("jdbc:postgresql://[^/?#\\s]+/[^/?#\\s]+(?:\\?[^\\s]*)?");

    private PostgresqlConnectorConfig() {
    }

    public static JdbcSourceConfig parseSource(JsonNode config) {
        ObjectNode jdbc = connection(config);
        String tablePath = jdbc.path("tablePath").asText("").trim();
        if (!tablePath.isEmpty()) {
            String[] parts = tablePath.split("\\.", -1);
            if (parts.length > 2) {
                throw new IllegalArgumentException("Expected table or schema.table for tablePath.");
            }
            jdbc.put("tablePath", parts.length == 1 ? quote(parts[0]) : quote(parts[0]) + "." + quote(parts[1]));
        }
        String id = jdbc.path("idField").asText("").trim();
        if (!id.isEmpty() && !IDENTIFIER.matcher(id).matches()) {
            throw new IllegalArgumentException("Invalid PostgreSQL idField.");
        }
        int partitions = positiveInt(jdbc, "partitionNum", 1);
        jdbc.put("splitCount", partitions);
        if (partitions > 1) {
            jdbc.put("cursorType", "LONG");
            jdbc.set("splitColumn", jdbc.path("partitionColumn"));
            jdbc.set("splitLowerBound", jdbc.path("partitionLowerBound"));
            jdbc.set("splitUpperBound", jdbc.path("partitionUpperBound"));
        }
        JdbcSourceConfig parsed = JdbcSourceConfigParser.parse(jdbc, IllegalArgumentException::new);
        if (partitions > 1 && new BigInteger(parsed.splitUpperBound()).subtract(new BigInteger(parsed.splitLowerBound()))
                .compareTo(BigInteger.valueOf(partitions)) < 0) {
            throw new IllegalArgumentException("partitionNum exceeds the integer range.");
        }
        return new JdbcSourceConfig(parsed.url(), DRIVER, parsed.username(), jdbc.path("password").asText(""),
                parsed.query(), parsed.tablePath(), parsed.readMode(), parsed.cursorField(), parsed.cursorType(),
                parsed.initialCursorValue(), parsed.pollIntervalMillis(), parsed.fetchSize(), parsed.maxPolls(),
                parsed.idField(), parsed.timestampField(), parsed.splitCount(), parsed.splitColumn(),
                parsed.splitLowerBound(), parsed.splitUpperBound());
    }

    public static JdbcSinkConfig parseSink(JsonNode config) {
        ObjectNode jdbc = connection(config);
        String schema = jdbc.path("schema").asText("").trim();
        String table = quote(jdbc.path("table").asText("").trim());
        jdbc.put("tablePath", schema.isEmpty() ? table : quote(schema) + "." + table);
        if (jdbc.hasNonNull("enableUpsert") && !jdbc.get("enableUpsert").isBoolean()) {
            throw new IllegalArgumentException("enableUpsert must be a boolean.");
        }
        jdbc.put("writeMode", jdbc.path("enableUpsert").asBoolean(false) ? "UPSERT" : "INSERT");
        jdbc.set("keyFields", jdbc.path("primaryKeys"));
        jdbc.put("batchSize", positiveInt(jdbc, "batchSize", 1000));
        jdbc.put("flushIntervalMillis", positiveInt(jdbc, "batchIntervalMs", 5000));
        JdbcSinkConfig parsed = JdbcSinkConfigParser.parse(jdbc, IllegalArgumentException::new);
        return new JdbcSinkConfig(parsed.url(), DRIVER, parsed.username(), jdbc.path("password").asText(""),
                parsed.tablePath(), parsed.writeMode(), parsed.fields(), parsed.keyFields(),
                parsed.batchSize(), parsed.flushIntervalMillis());
    }

    private static ObjectNode connection(JsonNode config) {
        if (!(config instanceof ObjectNode object) || !URL.matcher(object.path("url").asText("").trim()).matches()) {
            throw new IllegalArgumentException("Expected a jdbc:postgresql://host:port/database URL.");
        }
        return object.deepCopy().put("driver", DRIVER);
    }

    private static int positiveInt(JsonNode config, String key, int fallback) {
        if (!config.hasNonNull(key)) {
            return fallback;
        }
        JsonNode value = config.get(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.intValue() < 1) {
            throw new IllegalArgumentException(key + " must be a positive integer.");
        }
        return value.intValue();
    }

    public static String quote(String identifier) {
        if (!IDENTIFIER.matcher(identifier).matches()) {
            throw new IllegalArgumentException("Invalid PostgreSQL identifier: " + identifier);
        }
        return "\"" + identifier + "\"";
    }
}
