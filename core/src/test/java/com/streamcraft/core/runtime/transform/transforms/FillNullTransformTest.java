package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.FillNullConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FillNullTransformTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void fillsNullAndMissingWithTypedDefaultsAndPreservesExistingValuesAndMetadata() throws Exception {
        FillNullConfig config = FillNullConfig.parse(mapper.readTree("""
                {"rules":[{"field":"number","value":0},{"field":"bool","value":false},
                  {"field":"text","value":"001"},{"field":"zero","value":42},
                  {"field":"flag","value":true},{"field":"empty","value":"fallback"}]}
                """));
        DataEntity input = new DataEntity("id", 15L, Map.of("zero", 0, "flag", false, "empty", ""),
                Map.of("tag", "t")).withField("number", null);
        DataEntity output = FillNullTransformFactory.transform(input, config);
        assertEquals(input.withField("number", 0).withField("bool", false).withField("text", "001"), output);
        assertFalse(input.fields().containsKey("bool"));
    }

    @Test
    void controlsMissingAndEmptyStringsIndependentlyAndHonorsDottedKeyPrecedence() throws Exception {
        FillNullConfig config = FillNullConfig.parse(mapper.readTree("""
                {"fillMissing":false,"fillEmptyString":true,"rules":[
                  {"field":"nil","value":1},{"field":"missing","value":2},
                  {"field":"a.b","value":3},{"field":"space","value":"fallback"}]}
                """));
        DataEntity input = new DataEntity("id", 15L, Map.of("a.b", "", "a", Map.of("b", 9), "space", " "),
                Map.of()).withField("nil", null);
        DataEntity output = FillNullTransformFactory.transform(input, config);
        assertEquals(Map.of("a.b", 3, "a", Map.of("b", 9), "space", " ", "nil", 1), output.fields());
        assertEquals("", input.fields().get("a.b"));
    }

    @Test
    void createsIndependentContainerDefaultsWithoutOverwritingScalarParents() throws Exception {
        FillNullConfig config = FillNullConfig.parse(mapper.readTree("""
                {"rules":[{"field":"meta.details","value":{"items":[1,true]}},{"field":"flag.x","value":1}]}
                """));
        DataEntity input = new DataEntity("id", 2L, Map.of("flag", false), Map.of());
        DataEntity first = FillNullTransformFactory.transform(input, config);
        DataEntity second = FillNullTransformFactory.transform(input, config);
        assertEquals(input.withField("meta.details", Map.of("items", List.of(1, true))), first);
        assertNotSame(((Map<?, ?>) first.fields().get("meta")).get("details"),
                ((Map<?, ?>) second.fields().get("meta")).get("details"));
        assertSame(first, FillNullTransformFactory.transform(first, config));
    }

    @Test
    void rejectsAbsentNullAndDuplicateDefaultsAndNonBooleanOptions() {
        ObjectNode config = mapper.createObjectNode();
        ObjectNode rule = config.putArray("rules").addObject().put("field", "x");
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> FillNullConfig.parse(config)).getMessage().contains("rules[0].value"));
        rule.putNull("value");
        assertThrows(IllegalArgumentException.class, () -> FillNullConfig.parse(config));
        rule.put("value", 1);
        config.put("fillMissing", "false");
        assertThrows(IllegalArgumentException.class, () -> FillNullConfig.parse(config));
        config.put("fillMissing", true).withArray("rules").add(rule.deepCopy());
        assertThrows(IllegalArgumentException.class, () -> FillNullConfig.parse(config));
    }
}
