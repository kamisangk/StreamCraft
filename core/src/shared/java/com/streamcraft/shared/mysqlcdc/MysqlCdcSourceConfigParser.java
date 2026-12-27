package com.streamcraft.shared.mysqlcdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.streamcraft.shared.mysqlcdc.MysqlCdcSourceConfig.StartupMode;
import com.streamcraft.shared.validation.ConfigValidationError;
import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

public final class MysqlCdcSourceConfigParser {
    private static final Pattern IDENTIFIER = Pattern.compile("[\\p{L}\\p{N}_$-]{1,64}");
    private static final Pattern SERVER_ID = Pattern.compile("[0-9]+(?:-[0-9]+)?");

    private final JsonNode config;
    private final ValidationErrorFactory error;

    private MysqlCdcSourceConfigParser(JsonNode config, ValidationErrorFactory error) {
        this.config = config == null ? MissingNode.getInstance() : config;
        this.error = error;
    }

    public static MysqlCdcSourceConfig parse(JsonNode config, Function<String, IllegalArgumentException> error) {
        return parseValidated(config, issue -> error.apply(issue.defaultMessage()));
    }

    public static MysqlCdcSourceConfig parseValidated(JsonNode config, ValidationErrorFactory error) {
        return new MysqlCdcSourceConfigParser(config, error).parse();
    }

    private MysqlCdcSourceConfig parse() {
        String hostname = text("hostname", "");
        if (!hostname.matches("[\\p{L}\\p{N}_.:\\[\\]-]+")) {
            throw invalid("hostname");
        }
        int port = (int) number("port", 3306, 1, 65535);
        String username = text("username", "");
        String password = config.path("password").asText("");
        if (config.hasNonNull("password") && !config.get("password").isTextual()) {
            throw invalid("password");
        }
        String database = identifier("database");
        String table = identifier("table");
        String serverId = config.path("serverId").asText("").trim();
        int serverIdCount = serverIdCount(serverId);
        String timeZone = text("serverTimeZone", "UTC");
        try {
            ZoneId.of(timeZone);
        } catch (DateTimeException e) {
            throw invalid("serverTimeZone");
        }

        String mode = text("startupMode", "INITIAL").toUpperCase(Locale.ROOT);
        StartupMode startupMode;
        try {
            startupMode = StartupMode.valueOf(mode);
        } catch (IllegalArgumentException e) {
            throw invalid("startupMode");
        }
        String file = "";
        long position = 0;
        long timestamp = 0;
        if (startupMode == StartupMode.SPECIFIC) {
            file = text("startupFile", "");
            position = number("startupPosition", -1, 0, Long.MAX_VALUE);
        } else if (startupMode == StartupMode.TIMESTAMP) {
            timestamp = number("startupTimestampMillis", -1, 0, Long.MAX_VALUE);
        }
        int splitSize = (int) number("splitSize", 8096, 2, Integer.MAX_VALUE);
        int fetchSize = (int) number("fetchSize", 1024, 1, Integer.MAX_VALUE);
        String chunkKey = config.path("chunkKeyColumn").asText("").trim();
        if (config.hasNonNull("chunkKeyColumn") && (!config.get("chunkKeyColumn").isTextual()
                || !chunkKey.isEmpty() && !IDENTIFIER.matcher(chunkKey).matches())) {
            throw invalid("chunkKeyColumn");
        }
        if (config.hasNonNull("includeSchemaChanges") && !config.get("includeSchemaChanges").isBoolean()) {
            throw invalid("includeSchemaChanges");
        }
        MysqlCdcSourceConfig.OutputMode outputMode;
        try {
            outputMode = MysqlCdcSourceConfig.OutputMode.valueOf(text("outputMode", "ENVELOPE").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw invalid("outputMode");
        }
        return new MysqlCdcSourceConfig(hostname, port, username, password, database, table, serverId,
                serverIdCount, timeZone, startupMode, file, position, timestamp, splitSize, fetchSize,
                (int) number("connectTimeoutMillis", 30000, 250, Integer.MAX_VALUE),
                (int) number("connectMaxRetries", 3, 1, Integer.MAX_VALUE),
                (int) number("connectionPoolSize", 20, 2, Integer.MAX_VALUE),
                (int) number("heartbeatIntervalMillis", 30000, 0, Integer.MAX_VALUE),
                chunkKey, config.path("includeSchemaChanges").asBoolean(false), operations(), outputMode);
    }

    private Set<String> operations() {
        if (!config.hasNonNull("includeOperations")) {
            return MysqlCdcSourceConfig.ROW_OPERATIONS;
        }
        JsonNode operations = config.get("includeOperations");
        if (!operations.isArray() || operations.isEmpty()) {
            throw invalid("includeOperations");
        }
        Set<String> result = new HashSet<>();
        for (JsonNode operation : operations) {
            String code = operation.asText().trim().toLowerCase(Locale.ROOT);
            if (!MysqlCdcSourceConfig.ROW_OPERATIONS.contains(code)) {
                throw invalid("includeOperations");
            }
            result.add(code);
        }
        return Set.copyOf(result);
    }

    private int serverIdCount(String serverId) {
        if (!SERVER_ID.matcher(serverId).matches()) {
            throw invalid("serverId");
        }
        String[] parts = serverId.split("-");
        try {
            int first = Integer.parseInt(parts[0]);
            int last = Integer.parseInt(parts[parts.length - 1]);
            if (first < 1 || last < first) {
                throw invalid("serverId");
            }
            return last - first + 1;
        } catch (NumberFormatException e) {
            throw invalid("serverId");
        }
    }

    private String identifier(String field) {
        String value = text(field, "");
        if (!IDENTIFIER.matcher(value).matches()) {
            throw invalid(field);
        }
        return value;
    }

    private String text(String field, String defaultValue) {
        JsonNode node = config.path(field);
        if (config.hasNonNull(field) && !node.isTextual()) {
            throw invalid(field);
        }
        String value = node.asText(defaultValue).trim();
        if (value.isEmpty()) {
            throw invalid(field);
        }
        return value;
    }

    private long number(String field, long defaultValue, long min, long max) {
        JsonNode node = config.path(field);
        if (config.hasNonNull(field) && (!node.isIntegralNumber() || !node.canConvertToLong())) {
            throw invalid(field);
        }
        long value = node.asLong(defaultValue);
        if (value < min || value > max) {
            throw invalid(field);
        }
        return value;
    }

    private IllegalArgumentException invalid(String field) {
        return error.apply(new ValidationError("pipeline.validation.mysqlCdcSource.invalidField",
                "MySQL CDC Source config " + field + " is invalid.", field));
    }

    @FunctionalInterface
    public interface ValidationErrorFactory {
        IllegalArgumentException apply(ValidationError error);
    }

    public record ValidationError(String messageKey, String defaultMessage, Object... args)
            implements ConfigValidationError {
    }
}
