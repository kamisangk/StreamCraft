package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.FieldMapperConfig;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FieldMapperTransformTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void projectsInMappingOrderAndSetsMissingToNullByDefault() throws Exception {
        DataEntity input = new DataEntity("id", 42L, Map.of("user", Map.of("id", 7), "extra", false),
                Map.of("trace", "test"));
        FieldMapperConfig config = FieldMapperConfig.parse(JSON.readTree("""
                {"mappings":[{"source":"user.id","target":"number"},{"source":"absent","target":"other"}]}
                """));

        DataEntity output = FieldMapperTransformFactory.map(input, config);

        assertEquals(List.of("number", "other"), List.copyOf(output.fields().keySet()));
        assertEquals(7, output.fields().get("number"));
        assertNull(output.fields().get("other"));
        assertEquals(input.id(), output.id());
        assertEquals(input.timestamp(), output.timestamp());
        assertEquals(input.headers(), output.headers());
    }

    @Test
    void swapsFromOriginalFieldsAndRetainsUnmappedFields() throws Exception {
        DataEntity input = new DataEntity("id", 1L, Map.of("a", 1, "b", 2, "user.id", 3,
                "user", Map.of("id", 4), "extra", true), Map.of());
        FieldMapperConfig config = FieldMapperConfig.parse(JSON.readTree("""
                {"keepUnmappedFields":true,"mappings":[{"source":"a","target":"b"},
                 {"source":"b","target":"a"},{"source":"user.id","target":"out.id"}]}
                """));

        DataEntity output = FieldMapperTransformFactory.map(input, config);

        assertEquals(Map.of("a", 2, "b", 1, "out", Map.of("id", 3), "user", Map.of("id", 4), "extra", true),
                output.fields());
        assertEquals(3, input.fields().get("user.id"));
        assertEquals(1, input.fields().get("a"));
    }

    @Test
    void skipAndFailOnlyApplyToAbsentKeys() throws Exception {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("value", null);
        DataEntity input = new DataEntity("id", 1L, fields, Map.of());
        FieldMapperConfig skip = FieldMapperConfig.parse(JSON.readTree("""
                {"onMissingField":"SKIP","mappings":[{"source":"value","target":"present"},
                 {"source":"absent","target":"missing"}]}
                """));
        assertEquals(List.of("present"), List.copyOf(FieldMapperTransformFactory.map(input, skip).fields().keySet()));

        FieldMapperConfig fail = FieldMapperConfig.parse(JSON.readTree("""
                {"onMissingField":"FAIL","mappings":[{"source":"value","target":"value"}]}
                """));
        assertEquals(fields, FieldMapperTransformFactory.map(input, fail).fields());
        assertThrows(IllegalArgumentException.class,
                () -> FieldMapperTransformFactory.map(input.withoutField("value"), fail));
    }

    @Test
    void rejectsMalformedMappingsAndOptions() {
        for (String json : List.of("""
                {"mappings":[]}
                """, """
                {"mappings":[{"source":" ","target":"x"}]}
                """, """
                {"mappings":[{"source":"a","target":"x"},{"source":"b","target":"x"}]}
                """, """
                {"mappings":[{"source":"a","target":"x"}],"keepUnmappedFields":"false"}
                """, """
                {"mappings":[{"source":"a","target":"x"}],"onMissingField":"DROP"}
                """)) {
            assertThrows(IllegalArgumentException.class, () -> FieldMapperConfig.parse(JSON.readTree(json)));
        }
    }
}
