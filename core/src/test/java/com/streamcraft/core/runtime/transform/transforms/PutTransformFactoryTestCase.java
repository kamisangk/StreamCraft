package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.transform.transforms.PutTransformFactory.PutFunction;
import com.streamcraft.shared.transforms.PutConfig;
import com.streamcraft.shared.transforms.RenameConfig;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.util.InstantiationUtil;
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
    void serializedFunctionReusesNumbersAndIsolatesMutableJsonPerWrite() throws Exception {
        var config = new ObjectMapper().createObjectNode().put("field", "out").put("valueType", "NUMBER")
                .put("value", "1234.5");
        var number = InstantiationUtil.clone(new PutFunction(PutConfig.parse(config)));
        var input = entityWithNestedValue();
        Object first = number.map(input).fields().get("out");
        assertEquals(1234.5, first);
        assertSame(first, number.map(input).fields().get("out"));

        config.put("valueType", "JSON").put("value", "[{\"items\":[1,2]}]");
        var json = InstantiationUtil.clone(new PutFunction(PutConfig.parse(config)));
        var array = (List<?>) json.map(input).fields().get("out");
        var object = (Map<?, ?>) array.get(0);
        ((List<?>) object.get("items")).clear();
        object.clear();
        array.clear();
        assertEquals(List.of(Map.of("items", List.of(1, 2))), json.map(input).fields().get("out"));
    }

    @Test
    void serializedTemplateReadsEachRecordAndWritesOnlyTheSelectedBranch() throws Exception {
        var config = new ObjectMapper().createObjectNode().put("field", "a.out")
                .put("value", "${a.b}/${missing}/${a.b}");
        var template = InstantiationUtil.clone(new PutFunction(PutConfig.parse(config)));
        var input = entityWithNestedValue().withField("other", Map.of("key", 1));
        var output = template.map(input);
        assertEquals(Map.of("b", 42, "out", "42/null/42"), output.fields().get("a"));
        assertEquals(Map.of("b", 42), input.fields().get("a"));
        assertSame(input.fields().get("other"), output.fields().get("other"));
        var flat = new DataEntity("id", 1L, Map.of("a.b", 7, "a.out", 0), Map.of());
        assertEquals("7/null/7", template.map(flat).fields().get("a.out"));

        config.put("value", "${a.b}").put("valueType", "NUMBER");
        var reference = InstantiationUtil.clone(new PutFunction(PutConfig.parse(config)));
        assertEquals(7, reference.map(flat).fields().get("a.out"));
        assertEquals(input.withField("a.out", 42), reference.map(input));
    }

    @Test
    void deferredConversionsOnlyFailWhenTheTargetIsWritable() {
        var config = new ObjectMapper().createObjectNode().put("field", "a.b.child")
                .put("valueType", "NUMBER").put("overwrite", false);
        var protectedInput = entityWithNestedValue();
        var writable = protectedInput.withoutField("a").withField("text", "invalid");
        for (String value : List.of("${text}", "${broken")) {
            var function = new PutFunction(PutConfig.parse(config.put("value", value)));
            assertSame(protectedInput, function.map(protectedInput));
            assertThrows(IllegalArgumentException.class, () -> function.map(writable));
        }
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
