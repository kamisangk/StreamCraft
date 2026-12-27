package com.streamcraft.core.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.streamcraft.shared.fields.FieldPathSupport;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class DataEntityOrderTest {

    @Test
    void preservesFieldOrderThroughConstructionAndCopyMutation() {
        Map<String, Object> input = new LinkedHashMap<>();
        input.put("second", 2);
        input.put("first", 1);
        DataEntity entity = new DataEntity("id", 1L, input, Map.of());

        assertEquals(List.of("second", "first"), List.copyOf(entity.fields().keySet()));

        DataEntity extended = entity.withField("third", 3);
        assertEquals(List.of("second", "first", "third"),
                List.copyOf(extended.fields().keySet()));

        DataEntity withoutFirst = extended.withoutField("first");
        assertEquals(List.of("second", "third"), List.copyOf(withoutFirst.fields().keySet()));
    }

    @Test
    void fieldEditsReadPriorUpdatesAndIsolatePublishedRecords() {
        var original = new DataEntity("event", 42L, Map.of("user", Map.of("id", 1), "x.y", 2), Map.of("h", "v"));
        var edits = original.editFields();
        assertSame(original, edits.build());
        edits.put("user.name", "first");
        edits.put("x.y", null);
        assertEquals(FieldPathSupport.Lookup.found(null), edits.lookup("x.y"));
        edits.put("copy", edits.lookup("user").value());
        edits.remove("user.id");
        var first = edits.build();
        assertEquals(original.withField("user.name", "first").withField("x.y", null)
                .withField("copy", Map.of("id", 1, "name", "first")).withoutField("user.id"), first);
        edits.put("user.name", "second");
        assertEquals(Map.of("name", "second"), edits.build().fields().get("user"));
        assertEquals(Map.of("name", "first"), first.fields().get("user"));
        assertEquals(Map.of("id", 1), original.fields().get("user"));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "old")
    void updatesAndRemovesExactDottedKeyBeforeNestedValue(String oldValue) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a.b", oldValue);
        fields.put("a", Map.of("b", "nested"));
        DataEntity input = new DataEntity("id", 1L, fields, Map.of());

        DataEntity updated = input.withField("a.b", "flat");
        Map<String, Object> shared = FieldPathSupport.withField(fields, "a.b", "flat");
        assertEquals(Map.of("a.b", "flat", "a", Map.of("b", "nested")), updated.fields());
        assertEquals(List.of("a.b", "a"), List.copyOf(updated.fields().keySet()));
        assertEquals(updated.fields(), shared);
        assertNotSame(fields.get("a"), shared.get("a"));
        assertEquals(FieldPathSupport.Lookup.found(oldValue), FieldPathSupport.lookup(fields, "a.b"));
        assertEquals(fields, input.fields());

        DataEntity removed = updated.withoutField("a.b");
        assertEquals("nested", FieldPathSupport.lookup(removed.fields(), "a.b").value());
        assertEquals(Map.of(), removed.withoutField("a.b").fields());
        assertEquals("flat", updated.fields().get("a.b"));
    }

    @Test
    void missingDottedKeyCopiesOnlyTheModifiedEntityBranch() {
        Map<String, Object> fields = Map.of("a", Map.of("b", 1), "other", Map.of("c", 2));
        DataEntity input = new DataEntity("id", 1L, fields, Map.of());

        DataEntity updated = input.withField("a.b.c", 3);
        assertEquals(Map.of("a", Map.of("b", Map.of("c", 3)), "other", Map.of("c", 2)), updated.fields());
        assertSame(fields.get("other"), updated.fields().get("other"));
        assertEquals(updated.fields(), FieldPathSupport.withField(fields, "a.b.c", 3));
        assertEquals(Map.of("b", 1), input.fields().get("a"));
    }

    @ParameterizedTest
    @ValueSource(strings = {".", "..", ".a", "a.", "a..b"})
    void emptyPathSegmentsAreHandledAsLiteralKeys(String key) {
        Map<String, Object> fields = Map.of("a", 1);
        DataEntity input = new DataEntity("id", 1L, fields, Map.of());

        assertFalse(FieldPathSupport.wouldOverwrite(fields, key));
        DataEntity updated = input.withField(key, 2);
        assertTrue(FieldPathSupport.wouldOverwrite(updated.fields(), key));
        assertEquals(Map.of("a", 1, key, 2), updated.fields());
        assertEquals(updated.fields(), FieldPathSupport.withField(fields, key, 2));
        assertEquals(2, FieldPathSupport.lookup(updated.fields(), key).value());
        assertEquals(input, updated.withoutField(key));
        assertEquals(input, input.withoutField(key));
    }
}
