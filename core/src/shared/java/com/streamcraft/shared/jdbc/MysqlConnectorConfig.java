package com.streamcraft.shared.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Locale;
import java.util.function.Function;
import java.util.regex.Pattern;

public final class MysqlConnectorConfig {
    private static final String DRIVER = "com.mysql.cj.jdbc.Driver";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9_$]+");

    private MysqlConnectorConfig() {
    }

    public static JdbcSourceConfig parseSource(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseSourceValidated(config, issue -> error.apply(issue.defaultMessage()));
    }

    public static JdbcSourceConfig parseSourceValidated(JsonNode config, JdbcSourceConfigParser.ValidationErrorFactory error) {
        ObjectNode jdbc = normalizeConnection(config, field -> error.apply(invalidSourceField(field)));
        String table = jdbc.path("tablePath").asText("").trim();
        if (!table.isEmpty()) {
            String[] parts = table.split("\\.", -1);
            if (parts.length > 2 || java.util.Arrays.stream(parts).anyMatch(part -> !IDENTIFIER.matcher(part).matches())) {
                throw error.apply(invalidSourceField("tablePath"));
            }
            jdbc.put("tablePath", parts.length == 1 ? quote(parts[0]) : quote(parts[0]) + "." + quote(parts[1]));
        }
        int partitions = jdbc.path("partitionNum").asInt(1);
        if (jdbc.hasNonNull("partitionNum") && (!jdbc.get("partitionNum").isIntegralNumber()
                || !jdbc.get("partitionNum").canConvertToInt() || partitions < 1)) {
            throw error.apply(invalidSourceField("partitionNum"));
        }
        jdbc.put("splitCount", partitions);
        jdbc.set("splitColumn", jdbc.path("partitionColumn"));
        jdbc.set("splitLowerBound", jdbc.path("partitionLowerBound"));
        jdbc.set("splitUpperBound", jdbc.path("partitionUpperBound"));
        if (partitions > 1) {
            jdbc.put("cursorType", "LONG");
        }
        return JdbcSourceConfigParser.parseValidated(jdbc, error);
    }

    public static JdbcSinkConfig parseSink(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseSinkValidated(config, issue -> error.apply(issue.defaultMessage()));
    }

    public static JdbcSinkConfig parseSinkValidated(JsonNode config, JdbcSinkConfigParser.ValidationErrorFactory error) {
        Function<String, IllegalArgumentException> invalid = field -> error.apply(
                new JdbcSinkConfigParser.ValidationError("pipeline.validation.mysql.invalidField",
                        "MySQL connector config " + field + " is invalid.", field));
        ObjectNode jdbc = normalizeConnection(config, invalid);
        String database = jdbc.path("database").asText("").trim();
        String table = jdbc.path("table").asText("").trim();
        if (!database.isEmpty() && !IDENTIFIER.matcher(database).matches()) {
            throw invalid.apply("database");
        }
        if (!IDENTIFIER.matcher(table).matches()) {
            throw invalid.apply("table");
        }
        jdbc.put("tablePath", database.isEmpty() ? quote(table) : quote(database) + "." + quote(table));
        jdbc.set("keyFields", jdbc.path("primaryKeys"));
        jdbc.set("flushIntervalMillis", jdbc.path("batchIntervalMs"));
        if (!jdbc.hasNonNull("batchSize")) {
            jdbc.put("batchSize", 1000);
        }

        return JdbcSinkConfigParser.parseValidated(jdbc, error);
    }

    private static JdbcSourceConfigParser.ValidationError invalidSourceField(String field) {
        return new JdbcSourceConfigParser.ValidationError("pipeline.validation.mysql.invalidField",
                "MySQL connector config " + field + " is invalid.", field);
    }

    private static ObjectNode normalizeConnection(JsonNode config, Function<String, IllegalArgumentException> error) {
        ObjectNode jdbc = config instanceof ObjectNode object ? object.deepCopy() : JsonNodeFactory.instance.objectNode();
        String url = jdbc.path("url").asText("").trim();
        if (!url.toLowerCase(Locale.ROOT).startsWith("jdbc:mysql://") || url.length() <= "jdbc:mysql://".length()) {
            throw error.apply("url");
        }
        jdbc.put("driver", DRIVER);
        return jdbc;
    }

    private static String quote(String identifier) {
        return "`" + identifier + "`";
    }
}
