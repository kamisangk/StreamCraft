package com.streamcraft.shared.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Locale;
import java.util.Set;

/** Client options shared by submission validation and the Flink runtime. */
public final class KafkaOptions {

    public static final int FETCH_QUEUE_CAPACITY = 2_000;
    private static final Set<String> COMPRESSION_TYPES = Set.of("NONE", "GZIP", "SNAPPY", "LZ4", "ZSTD");

    private KafkaOptions() {}

    public record Source(String isolationLevel, int maxPollRecords, int fetchMaxBytes,
                         long partitionDiscoveryIntervalMs, long startupTimestampMillis) implements Serializable {}

    public record Sink(String keyField, String compressionType, int batchSizeBytes,
                       int lingerMs, int requestTimeoutMs) implements Serializable {}

    public static Source parseSource(JsonNode config) {
        String isolation = text(config, "isolationLevel", "READ_UNCOMMITTED").toUpperCase(Locale.ROOT);
        if (!"READ_UNCOMMITTED".equals(isolation) && !"READ_COMMITTED".equals(isolation)) {
            throw new IllegalArgumentException("Kafka isolationLevel must be READ_UNCOMMITTED or READ_COMMITTED.");
        }
        long timestamp = -1;
        if ("timestamp".equalsIgnoreCase(config.path("consumeMode").asText().trim())) {
            if (!config.hasNonNull("startupTimestampMillis")) {
                throw new IllegalArgumentException("Kafka timestamp mode requires startupTimestampMillis.");
            }
            timestamp = number(config, "startupTimestampMillis", -1, 0, Long.MAX_VALUE);
        }
        return new Source(isolation,
                (int) number(config, "maxPollRecords", 500, 1, FETCH_QUEUE_CAPACITY),
                (int) number(config, "fetchMaxBytes", 52_428_800, 1, Integer.MAX_VALUE),
                number(config, "partitionDiscoveryIntervalMs", 30_000, 1, Long.MAX_VALUE), timestamp);
    }

    public static String parseKeyField(JsonNode config) {
        String keyField = text(config, "keyField", "");
        if (keyField.startsWith(".") || keyField.endsWith(".") || keyField.contains("..")) {
            throw new IllegalArgumentException("Kafka keyField must be a field path.");
        }
        return keyField;
    }

    public static Sink parseSink(JsonNode config) {
        String compression = text(config, "compressionType", "NONE").toUpperCase(Locale.ROOT);
        if (!COMPRESSION_TYPES.contains(compression)) {
            throw new IllegalArgumentException("Kafka compressionType must be NONE, GZIP, SNAPPY, LZ4, or ZSTD.");
        }
        int linger = (int) number(config, "lingerMs", 0, 0, Integer.MAX_VALUE);
        int timeout = (int) number(config, "requestTimeoutMs", 30_000, 1, Integer.MAX_VALUE);
        if ((long) linger + timeout > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Kafka lingerMs + requestTimeoutMs must not exceed 2147483647.");
        }
        return new Sink(parseKeyField(config), compression,
                (int) number(config, "batchSizeBytes", 16_384, 0, Integer.MAX_VALUE), linger, timeout);
    }

    private static String text(JsonNode config, String field, String fallback) {
        if (!config.hasNonNull(field)) {
            return fallback;
        }
        JsonNode value = config.get(field);
        if (!value.isTextual()) {
            throw new IllegalArgumentException("Kafka " + field + " must be a string.");
        }
        return value.textValue().strip();
    }

    private static long number(JsonNode config, String field, long fallback, long min, long max) {
        if (!config.hasNonNull(field)) {
            return fallback;
        }
        JsonNode value = config.get(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < min || value.longValue() > max) {
            throw new IllegalArgumentException("Kafka " + field + " must be an integer from " + min + " to " + max + ".");
        }
        return value.longValue();
    }
}
