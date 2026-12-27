package com.streamcraft.shared.validation;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class PipelineNodeConfigValidationSupportTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void parserErrorsKeepTheirMessageKeysDefaultTextAndArgumentOrder() {
        var invalid = objectMapper.createObjectNode().put("mode", "unknown");
        var transform = assertThrows(IllegalArgumentException.class, () ->
                PipelineNodeConfigValidationSupport.validateTransformConfig("AGGREGATE", invalid, issue -> {
                    assertEquals("pipeline.validation.aggregate.unsupportedValue", issue.messageKey());
                    assertArrayEquals(new Object[] {"mode", "unknown"}, issue.args());
                    return new IllegalArgumentException(issue.defaultMessage());
                }));
        assertEquals("Aggregate config mode has unsupported value: unknown", transform.getMessage());

        var empty = objectMapper.createObjectNode();
        var source = assertThrows(IllegalArgumentException.class, () ->
                PipelineNodeConfigValidationSupport.validateSourceConfig("JDBC_SOURCE", empty, issue -> {
                    assertEquals("pipeline.validation.jdbcSource.required", issue.messageKey());
                    assertArrayEquals(new Object[] {"url"}, issue.args());
                    return new IllegalArgumentException(issue.defaultMessage());
                }));
        assertEquals("JDBC Source config url is required.", source.getMessage());
        var sink = assertThrows(IllegalArgumentException.class, () ->
                PipelineNodeConfigValidationSupport.validateSinkConfig("JDBC_SINK", empty, issue -> {
                    assertEquals("pipeline.validation.jdbcSink.required", issue.messageKey());
                    assertArrayEquals(new Object[] {"url"}, issue.args());
                    return new IllegalArgumentException(issue.defaultMessage());
                }));
        assertEquals("JDBC Sink config url is required.", sink.getMessage());
    }

    @Test
    void acceptsKafkaTransactionTimeoutWhenOmittedOrNull() throws Exception {
        var config = objectMapper.readTree("""
                {"bootstrapServers":"broker:9092","topic":"out","deliveryGuarantee":"AT_LEAST_ONCE",
                 "format":"JSON","authType":"NONE"}
                """);
        assertDoesNotThrow(() -> PipelineNodeConfigValidationSupport.validateSinkConfig("KAFKA_SINK", config,
                issue -> new IllegalArgumentException(issue.defaultMessage())));
        ((com.fasterxml.jackson.databind.node.ObjectNode) config).putNull("transactionTimeoutMs");
        assertDoesNotThrow(() -> PipelineNodeConfigValidationSupport.validateSinkConfig("KAFKA_SINK", config,
                issue -> new IllegalArgumentException(issue.defaultMessage())));
    }

    @Test
    void rejectsInvalidKafkaTransactionTimeoutBeforeSubmission() throws Exception {
        JsonNode config = objectMapper.readTree("""
                {"bootstrapServers":"broker:9092","topic":"out","deliveryGuarantee":"EXACTLY_ONCE",
                 "format":"JSON","authType":"NONE","transactionTimeoutMs":0}
                """);
        var exception = assertThrows(IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validateSinkConfig("KAFKA_SINK", config,
                        issue -> new IllegalArgumentException(issue.defaultMessage())));
        assertTrue(exception.getMessage().contains("transactionTimeoutMs"));
    }

    @Test
    void validatesKafkaSourceBoundsAndTimestampBeforeSubmission() {
        var config = objectMapper.createObjectNode().put("bootstrapServers", "broker:9092").put("groupId", "workers")
                .put("consumeMode", "timestamp").put("format", "JSON").put("authType", "NONE");
        config.putArray("topics").add("orders");
        assertInvalidKafkaSource(config, "startupTimestampMillis");
        assertInvalidKafkaSource(config.put("startupTimestampMillis", -1), "startupTimestampMillis");
        config.put("startupTimestampMillis", 0).put("isolationLevel", "READ_COMMITTED").put("maxPollRecords", 2000);
        assertDoesNotThrow(() -> PipelineNodeConfigValidationSupport.validateSourceConfig("KAFKA_SOURCE", config,
                issue -> new IllegalArgumentException(issue.defaultMessage())));
        assertInvalidKafkaSource(config.deepCopy().put("isolationLevel", "UNSAFE"), "isolationLevel");
        assertInvalidKafkaSource(config.deepCopy().put("maxPollRecords", 2001), "maxPollRecords");
        assertInvalidKafkaSource(config.deepCopy().put("maxPollRecords", 0), "maxPollRecords");
        assertInvalidKafkaSource(config.deepCopy().put("fetchMaxBytes", 2147483648L), "fetchMaxBytes");
        assertInvalidKafkaSource(config.deepCopy().put("partitionDiscoveryIntervalMs", 0), "partitionDiscoveryIntervalMs");
    }

    private void assertInvalidKafkaSource(JsonNode config, String field) {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validateSourceConfig("KAFKA_SOURCE", config,
                        issue -> new IllegalArgumentException(issue.defaultMessage())));
        assertTrue(exception.getMessage().contains(field), exception::getMessage);
    }

    @Test
    void validatesKafkaSinkClientOptionsBeforeSubmission() {
        var config = objectMapper.createObjectNode().put("bootstrapServers", "broker:9092").put("topic", "out")
                .put("deliveryGuarantee", "EXACTLY_ONCE").put("format", "JSON").put("authType", "NONE")
                .put("compressionType", "GZIP").put("keyField", "order.id").put("batchSizeBytes", 0).put("lingerMs", 0);
        assertDoesNotThrow(() -> PipelineNodeConfigValidationSupport.validateSinkConfig("KAFKA_SINK", config,
                issue -> new IllegalArgumentException(issue.defaultMessage())));
        assertInvalidKafkaSink(config.deepCopy().put("keyField", "order..id"), "keyField");
        assertInvalidKafkaSink(config.deepCopy().put("compressionType", "BROTLI"), "compressionType");
        assertInvalidKafkaSink(config.deepCopy().put("batchSizeBytes", -1), "batchSizeBytes");
        assertInvalidKafkaSink(config.deepCopy().put("lingerMs", 0.5), "lingerMs");
        assertInvalidKafkaSink(config.deepCopy().put("requestTimeoutMs", "1200"), "requestTimeoutMs");
        assertInvalidKafkaSink(config.deepCopy().put("requestTimeoutMs", 0), "requestTimeoutMs");
        assertInvalidKafkaSink(config.deepCopy().put("requestTimeoutMs", Integer.MAX_VALUE).put("lingerMs", 1),
                "requestTimeoutMs");
    }

    private void assertInvalidKafkaSink(JsonNode config, String field) {
        var exception = assertThrows(IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validateSinkConfig("KAFKA_SINK", config,
                        issue -> new IllegalArgumentException(issue.defaultMessage())));
        assertTrue(exception.getMessage().contains(field), exception::getMessage);
    }

    @Test
    void rejectsDeserializeCsvWithoutFieldNames() throws Exception {
        JsonNode config = objectMapper.readTree("""
                {
                  "field": "payload",
                  "targetField": "parsed",
                  "format": "CSV"
                }
                """);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validateTransformConfig(
                        "DESERIALIZE", config, issue -> new IllegalArgumentException(issue.defaultMessage())));

        assertTrue(exception.getMessage().contains("fieldNames"));
    }

    @Test
    void acceptsAggregateConfigThroughSharedValidation() throws Exception {
        JsonNode config = objectMapper.readTree("""
                {
                  "windowType": "COUNT",
                  "countWindowSize": 10,
                  "aggregations": [
                    {"function": "COUNT", "outputField": "record_count"}
                  ]
                }
                """);

        assertDoesNotThrow(() -> PipelineNodeConfigValidationSupport.validateTransformConfig(
                "AGGREGATE", config, issue -> new IllegalArgumentException(issue.defaultMessage())));
    }

    @Test
    void rejectsKafkaSourceWithoutTopics() throws Exception {
        JsonNode config = objectMapper.readTree("""
                {
                  "bootstrapServers": "127.0.0.1:9092",
                  "topics": [],
                  "groupId": "group-a",
                  "consumeMode": "earliest",
                  "authType": "NONE",
                  "format": "JSON"
                }
                """);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validateSourceConfig(
                        "KAFKA_SOURCE", config, issue -> new IllegalArgumentException(issue.defaultMessage())));

        assertTrue(exception.getMessage().contains("topic"));
    }

    @Test
    void previewRejectsTextKafkaSinkWithoutMessageField() throws Exception {
        JsonNode config = objectMapper.readTree("""
                {
                  "format": "TEXT"
                }
                """);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> PipelineNodeConfigValidationSupport.validatePreviewSink(
                        "KAFKA_SINK",
                        config,
                        issue -> new IllegalArgumentException(issue.defaultMessage())));

        assertTrue(exception.getMessage().contains("messageField"));
    }
}
