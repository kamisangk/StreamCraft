package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.JsonPathConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JsonPathTransformTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void extractsIndexesAndWildcardsFromBothMapsAndJsonText() throws Exception {
        var transform = transform("""
                {"sourceField":"event.body","mappings":[
                  {"path":"$.items[1].id","targetField":"out.second"},
                  {"path":"$.items[*].id","targetField":"out.ids"}]}
                """);
        var body = Map.of("items", List.of(Map.of("id", 3), Map.of("id", 9)));
        for (Object source : List.of(body, JSON.writeValueAsString(body))) {
            DataEntity input = new DataEntity("id", 2L, Map.of("event", Map.of("body", source)), Map.of("key", "v"));
            DataEntity output = transform.map(input);
            assertEquals(Map.of("second", 9, "ids", List.of(3, 9)), output.fields().get("out"));
            assertEquals(input.fields().get("event"), output.fields().get("event"));
            assertEquals(input.headers(), output.headers());
            assertEquals(input.id(), output.id());
            assertEquals(input.timestamp(), output.timestamp());
            assertFalse(input.fields().containsKey("out"));
        }
    }

    @Test
    void missingSourceAndEmptyMatchesWriteNullByDefault() throws Exception {
        var transform = transform("""
                {"sourceField":"body","mappings":[{"path":"$.missing","targetField":"value"},
                  {"path":"$.items[*].id","targetField":"ids"}]}
                """);
        for (DataEntity input : List.of(entity("{\"items\":[]}"), entity("{}").withoutField("body"))) {
            DataEntity output = transform.map(input);
            assertTrue(output.fields().containsKey("value"));
            assertTrue(output.fields().containsKey("ids"));
            assertNull(output.fields().get("value"));
            assertNull(output.fields().get("ids"));
        }
    }

    @Test
    void strictModeDistinguishesMissingPathsFromExplicitNullAndEmptyArrays() throws Exception {
        var transform = transform("""
                {"sourceField":"body","ignoreMissingPath":false,
                 "mappings":[{"path":"$.value","targetField":"result"}]}
                """);
        assertThrows(IllegalArgumentException.class, () -> transform.map(entity("{}")));
        assertNull(transform.map(entity("{\"value\":null}")).fields().get("result"));
        assertEquals(List.of(), transform.map(entity("{\"value\":[]}")).fields().get("result"));
    }

    @Test
    void malformedSourceDoesNotLeakContentOrCountAsMissing() throws Exception {
        var transform = transform("""
                {"sourceField":"body","mappings":[{"path":"$.value","targetField":"result"}]}
                """);
        var error = assertThrows(IllegalArgumentException.class, () -> transform.map(entity("{private-value")));
        assertFalse(error.getMessage().contains("private-value"));
    }

    @Test
    void rejectsInvalidPathsTargetsAndOptionsBeforeExecution() {
        for (String json : List.of("""
                {"sourceField":"body","mappings":[{"path":"$.items[","targetField":"result"}]}
                """, """
                {"sourceField":"body","mappings":[{"path":"$.x","targetField":"result"},
                  {"path":"$.y","targetField":"result"}]}
                """, """
                {"sourceField":"body","ignoreMissingPath":1,"mappings":[{"path":"$.x","targetField":"result"}]}
                """, """
                {"mappings":[{"path":"$.x","targetField":"result"}]}
                """)) {
            assertThrows(IllegalArgumentException.class, () -> JsonPathConfig.parse(JSON.readTree(json)));
        }
    }

    private static JsonPathTransformFactory.ExtractFields transform(String json) throws Exception {
        var transform = new JsonPathTransformFactory.ExtractFields(JsonPathConfig.parse(JSON.readTree(json)));
        transform.open(null);
        return transform;
    }

    private static DataEntity entity(String body) {
        return new DataEntity("id", 1L, Map.of("body", body), Map.of());
    }
}
