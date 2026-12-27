package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class KafkaPayloadCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void preservesJsonPayloadShape() throws Exception {
        KafkaSinkConfig config = KafkaSinkConfig.from(objectMapper.readTree("""
                {"bootstrapServers":"broker:9092","topic":"out","deliveryGuarantee":"AT_LEAST_ONCE","format":"JSON"}
                """));

        assertEquals("{\"name\":\"Ada\"}", KafkaPayloadCodec.encode(
                config,
                new DataEntity("1", 1L, Map.of("name", "Ada"), Map.of()),
                objectMapper));
    }

    @Test
    void preservesTheRecordIdByDefaultAndSupportsNestedAndLiteralKeys() throws Exception {
        var json = objectMapper.createObjectNode().put("bootstrapServers", "broker:9092").put("topic", "out")
                .put("deliveryGuarantee", "EXACTLY_ONCE");
        var event = new DataEntity("old-id", 1L, Map.of("customer", Map.of("id", 42)), Map.of());
        var original = KafkaPayloadCodec.encodeRecord(KafkaSinkConfig.from(json), event, objectMapper);
        assertEquals("old-id", original.key());

        json.put("keyField", "customer.id");
        var keyed = KafkaPayloadCodec.encodeRecord(KafkaSinkConfig.from(json), event, objectMapper);
        assertEquals("42", keyed.key());
        assertEquals(original.value(), keyed.value());

        json.put("format", "TEXT").put("messageField", "message");
        var text = new DataEntity("old-id", 1L, Map.of("customer", Map.of("id", 42),
                "customer.id", "literal", "message", "payload"), Map.of());
        assertEquals(new KafkaPayloadRecord("literal", "payload"),
                KafkaPayloadCodec.encodeRecord(KafkaSinkConfig.from(json), text, objectMapper));
        json.put("keyField", "missing");
        assertThrows(IllegalArgumentException.class,
                () -> KafkaPayloadCodec.encodeRecord(KafkaSinkConfig.from(json), text, objectMapper));
    }

    @Test
    void prefersLiteralDottedFieldBeforeNestedLookup() throws Exception {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("payload.text", "literal");
        fields.put("payload", Map.of("text", "nested"));
        KafkaSinkConfig config = KafkaSinkConfig.from(objectMapper.readTree("""
                {"bootstrapServers":"broker:9092","topic":"out","deliveryGuarantee":"NONE","format":"TEXT","messageField":"payload.text"}
                """));

        assertEquals("literal", KafkaPayloadCodec.encode(
                config,
                new DataEntity("1", 1L, fields, Map.of()),
                objectMapper));
    }

    @Test
    void previewResolvesTheConfiguredKeyWithoutRequiringProducerSettings() throws Exception {
        var config = KafkaSinkConfig.fromPreview(objectMapper.readTree("""
                {"format":"JSON","keyField":"id","requestTimeoutMs":0}
                """));
        var event = new DataEntity("old-id", 1L, Map.of("id", 42), Map.of());
        assertEquals("42", KafkaPayloadCodec.encodeRecord(config, event, objectMapper).key());
    }

    @Test
    void rejectsMissingTextField() throws Exception {
        KafkaSinkConfig config = KafkaSinkConfig.from(objectMapper.readTree("""
                {"bootstrapServers":"broker:9092","topic":"out","deliveryGuarantee":"EXACTLY_ONCE","format":"TEXT","messageField":"payload"}
                """));

        assertThrows(IllegalArgumentException.class, () -> KafkaPayloadCodec.encode(
                config,
                new DataEntity("1", 1L, Map.of(), Map.of()),
                objectMapper));
    }
}
