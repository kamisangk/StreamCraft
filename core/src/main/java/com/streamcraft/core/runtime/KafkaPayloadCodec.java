package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import java.io.IOException;
import java.util.Map;

/** Encodes Kafka Sink payloads without owning any Kafka producer lifecycle. */
final class KafkaPayloadCodec {

    private KafkaPayloadCodec() {}

    static KafkaPayloadRecord encodeRecord(KafkaSinkConfig config, DataEntity value, ObjectMapper objectMapper)
            throws IOException {
        String payload = encode(config, value, objectMapper);
        String keyField = config.options().keyField();
        if (keyField.isEmpty()) {
            return new KafkaPayloadRecord(value.id(), payload);
        }
        Object key = resolveMessageFieldValue(value.fields(), keyField);
        if (key == null) {
            throw new IllegalArgumentException("Kafka Sink requires a non-null keyField value for " + keyField + ".");
        }
        return new KafkaPayloadRecord(encodeField(key, objectMapper), payload);
    }

    static String encode(KafkaSinkConfig config, DataEntity value, ObjectMapper objectMapper) throws IOException {
        if (config == null) {
            throw new IllegalArgumentException("Kafka Sink config is required.");
        }
        if (value == null) {
            throw new IllegalArgumentException("Kafka Sink cannot encode a null record.");
        }
        return encode(config.format(), config.messageField(), value, objectMapper);
    }

    static String encode(String format, String messageField, DataEntity value, ObjectMapper objectMapper)
            throws IOException {
        if (objectMapper == null) {
            throw new IllegalArgumentException("Kafka Sink object mapper is required.");
        }
        if ("JSON".equals(format)) {
            if (value == null) {
                throw new IllegalArgumentException("Kafka Sink cannot encode a null record.");
            }
            return objectMapper.writeValueAsString(value.fields());
        }
        Object fieldValue = resolveMessageFieldValue(value == null ? null : value.fields(), messageField);
        if (fieldValue == null) {
            throw new IllegalArgumentException("Kafka Sink TEXT format requires a non-null messageField value.");
        }
        return encodeField(fieldValue, objectMapper);
    }

    private static String encodeField(Object fieldValue, ObjectMapper objectMapper) throws IOException {
        if (fieldValue instanceof String stringValue) {
            return stringValue;
        }
        if (fieldValue instanceof Number || fieldValue instanceof Boolean) {
            return String.valueOf(fieldValue);
        }
        return objectMapper.writeValueAsString(fieldValue);
    }

    static Object resolveMessageFieldValue(Map<String, Object> fields, String messageField) {
        if (fields == null || messageField == null || messageField.isBlank()) {
            return null;
        }
        if (fields.containsKey(messageField)) {
            return fields.get(messageField);
        }

        Object current = fields;
        for (String segment : messageField.split("\\.", -1)) {
            if (segment.isEmpty() || !(current instanceof Map<?, ?> currentMap)) {
                return null;
            }
            current = currentMap.get(segment);
            if (current == null) {
                return null;
            }
        }
        return current;
    }
}
