package com.streamcraft.core.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig.CursorType;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig.ReadMode;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class InfluxDbResultDecoder {
    private static final Logger LOG = LoggerFactory.getLogger(InfluxDbResultDecoder.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final InfluxDbSourceConfig config;
    private final String timestampField;

    record Row(DataEntity entity, String cursor, String id) {
    }

    InfluxDbResultDecoder(InfluxDbSourceConfig config) {
        this.config = config;
        timestampField = config.timestampField().isBlank() ? "time" : config.timestampField();
    }

    List<Row> decode(String response) throws JsonProcessingException {
        JsonNode root = JSON.readTree(response);
        checkError(root);
        List<Row> rows = new ArrayList<>();
        for (JsonNode result : root.path("results")) {
            checkError(result);
            for (JsonNode series : result.path("series")) {
                decodeSeries(series, rows);
            }
        }
        if (config.readMode() == ReadMode.INCREMENTAL && !config.cursorField().isBlank()) {
            rows.sort(cursorOrder().thenComparing(Row::id, Comparator.nullsFirst(Comparator.naturalOrder())));
        }
        return rows;
    }

    private static void checkError(JsonNode response) {
        String error = response.path("error").asText("");
        if (!error.isBlank()) {
            throw new IllegalStateException(error);
        }
    }

    private void decodeSeries(JsonNode series, List<Row> rows) {
        List<String> columns = new ArrayList<>();
        series.path("columns").forEach(column -> columns.add(column.asText()));
        Map<String, Object> common = new LinkedHashMap<>();
        common.put("_measurement", series.path("name").asText(""));
        series.path("tags").fields().forEachRemaining(tag ->
                common.put(tag.getKey(), JSON.convertValue(tag.getValue(), Object.class)));
        for (JsonNode values : series.path("values")) {
            Map<String, Object> fields = new LinkedHashMap<>(common);
            for (int i = 0; i < Math.min(columns.size(), values.size()); i++) {
                fields.put(columns.get(i), JSON.convertValue(values.get(i), Object.class));
            }
            if (missing(fields, config.cursorField(), "cursorField") || missing(fields, config.idField(), "idField")) {
                continue;
            }
            Object cursor = config.cursorField().isBlank() ? null : fields.get(config.cursorField());
            String id = config.idField().isBlank() ? null : fields.get(config.idField()).toString();
            String entityId = id != null ? id : fields.get("_measurement") + ":" + fields.getOrDefault(timestampField, "");
            DataEntity entity = new DataEntity(entityId, eventTime(fields.get(timestampField)), fields, headers(fields));
            rows.add(new Row(entity, cursorString(cursor), id));
        }
    }

    private static boolean missing(Map<String, Object> fields, String field, String option) {
        if (field.isBlank() || fields.get(field) != null) {
            return false;
        }
        LOG.warn("Skipping InfluxDB row with null {} {}", option, field);
        return true;
    }

    private Map<String, String> headers(Map<String, Object> fields) {
        Map<String, String> headers = new HashMap<>();
        headers.put("source", "influxdb");
        headers.put("readMode", config.readMode().name());
        headers.put("database", config.database());
        if (fields.get("_measurement") != null) {
            headers.put("measurement", fields.get("_measurement").toString());
        }
        if (!config.cursorField().isBlank()) {
            headers.put("cursorField", config.cursorField());
        }
        return headers;
    }

    private Comparator<Row> cursorOrder() {
        return switch (config.cursorType()) {
            case LONG -> Comparator.comparingLong(row -> Long.parseLong(row.cursor()));
            case DOUBLE -> Comparator.comparingDouble(row -> Double.parseDouble(row.cursor()));
            case TIMESTAMP -> Comparator.comparing(row -> Instant.parse(row.cursor()));
            case STRING -> Comparator.comparing(Row::cursor);
        };
    }

    private String cursorString(Object value) {
        if (config.cursorType() == CursorType.TIMESTAMP && value instanceof Number number) {
            return instant(number.longValue(), config.epoch()).toString();
        }
        return value == null ? null : value.toString();
    }

    // Checkpoints retain sub-millisecond precision even though Flink event timestamps are milliseconds.
    static Instant instant(long value, String epoch) {
        return switch (epoch) {
            case "n" -> Instant.EPOCH.plusNanos(value);
            case "u", "us" -> Instant.EPOCH.plus(value, ChronoUnit.MICROS);
            case "s" -> Instant.ofEpochSecond(value);
            case "m" -> Instant.EPOCH.plus(value, ChronoUnit.MINUTES);
            case "h" -> Instant.EPOCH.plus(value, ChronoUnit.HOURS);
            default -> Instant.ofEpochMilli(value);
        };
    }

    private long eventTime(Object value) {
        if (value instanceof Number number) {
            long raw = number.longValue();
            return switch (config.epoch()) {
                case "n" -> raw / 1_000_000L;
                case "u", "us" -> raw / 1_000L;
                default -> instant(raw, config.epoch()).toEpochMilli();
            };
        }
        if (value instanceof String text) {
            try {
                return Instant.parse(text).toEpochMilli();
            } catch (DateTimeParseException invalidInstant) {
                try {
                    return Timestamp.valueOf(text).getTime();
                } catch (IllegalArgumentException invalidTimestamp) {
                    // Fall back to ingestion time for unrecognized timestamps.
                }
            }
        }
        return System.currentTimeMillis();
    }
}
