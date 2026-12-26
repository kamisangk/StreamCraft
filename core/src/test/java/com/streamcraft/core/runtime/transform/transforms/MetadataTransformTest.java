package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.MetadataConfig;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MetadataTransformTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void projectsMetadataIntoExistingFieldsWithoutChangingInput() throws Exception {
        DataEntity input = new DataEntity("event-1", 1700000000123L,
                Map.of("id", "old", "meta", Map.of("keep", true), "payload", 42),
                Map.of("topic", "orders", "trace.id", "abc"));
        MetadataConfig config = MetadataConfig.parse(MAPPER.readTree("""
                {"mappings":[
                  {"source":"ID","targetField":"id"},
                  {"source":"TIMESTAMP","targetField":"meta.time"},
                  {"source":"HEADER","headerKey":"topic","targetField":"meta.topic"},
                  {"source":"HEADER","headerKey":"trace.id","targetField":"trace"}
                ]}
                """));

        DataEntity result = MetadataTransformFactory.transform(input, config);

        assertEquals(Map.of("id", "event-1", "payload", 42, "trace", "abc",
                "meta", Map.of("keep", true, "time", 1700000000123L, "topic", "orders")), result.fields());
        assertEquals(input.id(), result.id());
        assertEquals(input.timestamp(), result.timestamp());
        assertEquals(input.headers(), result.headers());
        assertEquals(Map.of("id", "old", "meta", Map.of("keep", true), "payload", 42), input.fields());
    }

    @Test
    void preservesExactHeaderKeysAndUpdatesExistingFlatDottedTargets() throws Exception {
        DataEntity input = new DataEntity("id", 1L, Map.of("meta.key", "old", "meta", Map.of("key", "nested")),
                Map.of(" key ", "exact", "key", "trimmed"));
        MetadataConfig config = MetadataConfig.parse(MAPPER.readTree("""
                {"mappings":[{"source":"HEADER","headerKey":" key ","targetField":"meta.key"}]}
                """));

        DataEntity result = MetadataTransformFactory.transform(input, config);

        assertEquals(Map.of("meta.key", "exact", "meta", Map.of("key", "nested")), result.fields());
    }

    @Test
    void defaultsToWritingNullForAbsentHeaderAndNullId() throws Exception {
        DataEntity input = new DataEntity(null, 0L, Map.of("topic", "old"), Map.of("Topic", "case-sensitive"));
        MetadataConfig config = MetadataConfig.parse(MAPPER.readTree("""
                {"mappings":[
                  {"source":"HEADER","headerKey":"topic","targetField":"topic"},
                  {"source":"ID","targetField":"id"}
                ]}
                """));

        DataEntity result = MetadataTransformFactory.transform(input, config);

        assertTrue(result.fields().containsKey("topic"));
        assertNull(result.fields().get("topic"));
        assertTrue(result.fields().containsKey("id"));
        assertNull(result.fields().get("id"));
    }

    @Test
    void skipsOnlyMissingMappingsAndKeepsEmptyValuesAndZeroTimestamp() throws Exception {
        DataEntity input = new DataEntity("id", 0L, Map.of("topic", "old"), Map.of("empty", ""));
        MetadataConfig config = MetadataConfig.parse(MAPPER.readTree("""
                {"onMissingField":"SKIP","mappings":[
                  {"source":"HEADER","headerKey":"topic","targetField":"topic"},
                  {"source":"HEADER","headerKey":"empty","targetField":"key"},
                  {"source":"TIMESTAMP","targetField":"time"}
                ]}
                """));

        DataEntity result = MetadataTransformFactory.transform(input, config);

        assertEquals(Map.of("topic", "old", "key", "", "time", 0L), result.fields());
    }

    @Test
    void failsWithMissingHeaderNameAndLeavesInputIntact() throws Exception {
        DataEntity input = new DataEntity("id", 1L, Map.of(), Map.of());
        MetadataConfig config = MetadataConfig.parse(MAPPER.readTree("""
                {"onMissingField":"FAIL","mappings":[
                  {"source":"ID","targetField":"recordId"},
                  {"source":"HEADER","headerKey":"topic","targetField":"source"}
                ]}
                """));

        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> MetadataTransformFactory.transform(input, config));

        assertTrue(failure.getMessage().contains("topic"));
        assertTrue(input.fields().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "{\"mappings\":[]}",
            "{\"mappings\":[{\"source\":\"UNKNOWN\",\"targetField\":\"x\"}]}",
            "{\"mappings\":[{\"source\":\"HEADER\",\"targetField\":\"x\"}]}",
            "{\"mappings\":[{\"source\":\"HEADER\",\"headerKey\":\" \",\"targetField\":\"x\"}]}",
            "{\"mappings\":[{\"source\":\"HEADER\",\"headerKey\":3,\"targetField\":\"x\"}]}",
            "{\"mappings\":[{\"source\":\"ID\"}]}",
            "{\"mappings\":[{\"source\":\"ID\",\"targetField\":\"bad..path\"}]}",
            "{\"mappings\":[{\"source\":\"ID\",\"targetField\":\"x\"},{\"source\":\"TIMESTAMP\",\"targetField\":\" x \"}]}",
            "{\"mappings\":[{\"source\":\"ID\",\"targetField\":\"x\"}],\"onMissingField\":\"IGNORE\"}"
    })
    void rejectsInvalidConfig(String json) {
        assertThrows(IllegalArgumentException.class, () -> MetadataConfig.parse(MAPPER.readTree(json)));
    }
}
