package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.PutConfig;
import com.streamcraft.shared.transforms.RenameConfig;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PutTransformFactoryTestCase {

    @Test
    void resolvesNestedReferenceAsValue() {
        DataEntity entity = entityWithNestedValue();

        assertEquals(42, PutTransformFactory.resolveValue(entity, "${a.b}"));
    }

    @Test
    void resolvesNestedReferenceInsideText() {
        DataEntity entity = entityWithNestedValue();

        assertEquals("value=42", PutTransformFactory.resolveValue(entity, "value=${a.b}"));
    }

    @Test
    void exactFlatKeyTakesPrecedenceOverNestedPath() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a.b", "flat");
        fields.put("a", Map.of("b", "nested"));
        DataEntity entity = new DataEntity("id", 1L, fields, Map.of());

        assertEquals("flat", PutTransformFactory.resolveValue(entity, "${a.b}"));
        assertEquals("value=flat", PutTransformFactory.resolveValue(entity, "value=${a.b}"));
    }

    @Test
    void putRespectsOverwriteForNullDottedKeyAndReadsBackTheNewValue() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a.b", null);
        DataEntity input = new DataEntity("id", 1L, fields, Map.of());
        var config = new ObjectMapper().createObjectNode().put("field", "a.b").put("value", "new");

        assertSame(input, PutTransformFactory.put(input, PutConfig.parse(config.put("overwrite", false))));
        DataEntity updated = PutTransformFactory.put(input, PutConfig.parse(config.put("overwrite", true)));
        assertEquals(Map.of("a.b", "new"), updated.fields());
        assertEquals("new", PutTransformFactory.resolveValue(updated, "${a.b}"));
        assertEquals(fields, input.fields());
    }

    @Test
    void convertsTypedLiteralsAndResolvedReferences() {
        var config = new ObjectMapper().createObjectNode().put("field", "out").put("value", "${a.b}");
        var entity = entityWithNestedValue();
        assertEquals(42, PutTransformFactory.put(entity, PutConfig.parse(config)).fields().get("out"));
        assertEquals("42", PutTransformFactory.put(entity, PutConfig.parse(config.put("valueType", "STRING"))).fields().get("out"));
        config.put("valueType", "JSON").put("value", "{\"n\":${a.b}}");
        assertEquals(Map.of("n", 42), PutTransformFactory.put(entity, PutConfig.parse(config)).fields().get("out"));
        config.put("valueType", "NUMBER").put("value", "3.5");
        assertEquals(3.5, PutTransformFactory.put(entity, PutConfig.parse(config)).fields().get("out"));
        assertThrows(IllegalArgumentException.class, () -> PutConfig.parse(config.put("value", "1 2")));
        config.put("valueType", "BOOLEAN").put("value", "false");
        assertEquals(false, PutTransformFactory.put(entity, PutConfig.parse(config)).fields().get("out"));
        assertThrows(IllegalArgumentException.class, () -> PutConfig.parse(config.put("value", "invalid")));
    }

    @Test
    void protectsNestedAndNullFieldsWithoutLosingRenameSources() {
        var entity = entityWithNestedValue().withField("out", null);
        var config = new ObjectMapper().createObjectNode().put("overwrite", false);
        for (String target : java.util.List.of("a.b", "a.b.child", "out")) {
            assertSame(entity, PutTransformFactory.put(entity, PutConfig.parse(config.put("field", target))));
        }
        config.putObject("mapping").put("a.b", "out");
        assertEquals(entity, RenameTransformFactory.rename(entity, RenameConfig.parse(config)));
        config.put("overwrite", true);
        assertEquals(Map.of("out", 42), RenameTransformFactory.rename(entity, RenameConfig.parse(config)).fields());
        config.putObject("mapping").put("missing", "out");
        assertEquals(entity, RenameTransformFactory.rename(entity, RenameConfig.parse(config)));
        config.put("ignoreMissingField", false);
        assertThrows(IllegalArgumentException.class, () -> RenameTransformFactory.rename(entity, RenameConfig.parse(config)));
    }

    private static DataEntity entityWithNestedValue() {
        return new DataEntity("id", 1L, Map.of("a", Map.of("b", 42)), Map.of());
    }
}
