package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.StringProcessConfig;
import java.util.Map;
import org.junit.jupiter.api.Test;

class StringProcessTransformTest {

    private final ObjectNode config = new ObjectMapper().createObjectNode()
            .put("sourceField", "s").put("targetField", "out");

    @Test
    void trimsAndChangesCaseIncludingEmptyInput() {
        assertEquals("hello", process("TRIM", "  hello\t"));
        assertEquals("", process("TRIM", ""));
        assertEquals("HELLO", process("UPPER", "hello"));
        assertEquals("hello", process("LOWER", "HELLO"));
    }

    @Test
    void substringUsesZeroBasedCodePointsAndClampsBoundsWithoutOverflow() {
        config.put("start", 1).put("length", 1);
        assertEquals("🙂", process("SUBSTRING", "a🙂b"));
        config.put("length", Integer.MAX_VALUE);
        assertEquals("🙂b", process("SUBSTRING", "a🙂b"));
        config.put("start", 4);
        assertEquals("", process("SUBSTRING", "a🙂b"));
    }

    @Test
    void padsToAMinimumWidthWithoutSplittingCodePoints() {
        config.put("length", 4).put("pad", "🙂-");
        assertEquals("🙂-🙂X", process("LPAD", "X"));
        assertEquals("X🙂-🙂", process("RPAD", "X"));
        assertEquals("abcde", process("LPAD", "abcde"));
    }

    @Test
    void concatReadsOriginalFieldsSkipsNullsAndRetainsEmptyStrings() {
        config.put("operation", "CONCAT").put("separator", " | ")
                .putArray("fields").add("missing").add("nil").add("out").add("nested.n").add("empty");
        DataEntity input = new DataEntity("id", 3L, Map.of("s", "start", "out", "old", "nested", Map.of("n", 0),
                "empty", ""), Map.of("header", "v")).withField("nil", null);
        DataEntity result = StringProcessTransformFactory.transform(input, StringProcessConfig.parse(config));
        assertEquals(input.withField("out", "start | old | 0 | "), result);
        assertEquals("old", input.fields().get("out"));
    }

    @Test
    void keepsExistingTargetForMissingAndNullSources() {
        StringProcessConfig parsed = StringProcessConfig.parse(config.put("operation", "UPPER"));
        DataEntity missing = new DataEntity("id", 0L, Map.of("out", "old"), Map.of());
        assertSame(missing, StringProcessTransformFactory.transform(missing, parsed));
        DataEntity nil = missing.withField("s", null);
        assertSame(nil, StringProcessTransformFactory.transform(nil, parsed));
    }

    @Test
    void rejectsInvalidOperationAndOperationSpecificArguments() {
        config.put("operation", "unknown");
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(config));
        config.put("operation", "SUBSTRING").put("start", -1).put("length", 2);
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(config));
        config.put("operation", "LPAD").put("pad", "");
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(config));
        config.put("pad", "x").put("length", Integer.MAX_VALUE);
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(config));
        config.put("operation", "CONCAT").putArray("fields").add(42);
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(config));
    }

    private Object process(String operation, String value) {
        StringProcessConfig parsed = StringProcessConfig.parse(config.put("operation", operation));
        DataEntity input = new DataEntity("id", 0L, Map.of("s", value), Map.of());
        return StringProcessTransformFactory.transform(input, parsed).fields().get("out");
    }
}
