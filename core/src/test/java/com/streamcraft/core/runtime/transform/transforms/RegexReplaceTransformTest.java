package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.RegexReplaceConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RegexReplaceTransformTest {

    private final ObjectNode config = new ObjectMapper().createObjectNode()
            .put("sourceField", "s").put("targetField", "result").put("pattern", "(?<key>[a-z])=([0-9])");

    @Test
    void replacesAllByDefaultAndSupportsCapturesAndEscapedLiterals() {
        config.put("replacement", "${key}:\\$$2\\\\");
        DataEntity input = new DataEntity("id", 11L, Map.of("s", "x=1 y=2"), Map.of("tag", "t"));
        DataEntity result = RegexReplaceTransformFactory.transform(input, RegexReplaceConfig.parse(config));
        assertEquals(input.withField("result", "x:$1\\ y:$2\\"), result);

        config.put("replaceAll", false).put("replacement", "$2-$1").put("targetField", "s");
        assertEquals(input.withField("s", "1-x y=2"),
                RegexReplaceTransformFactory.transform(input, RegexReplaceConfig.parse(config)));
        assertEquals("x=1 y=2", input.fields().get("s"));
    }

    @Test
    void emptyReplacementDeletesMatchesAndUnmatchedTextIsCopied() {
        RegexReplaceConfig parsed = RegexReplaceConfig.parse(config.put("replacement", ""));
        DataEntity input = new DataEntity("id", 11L, Map.of(), Map.of());
        assertSame(input, RegexReplaceTransformFactory.transform(input, parsed));
        DataEntity empty = input.withField("s", null);
        assertSame(empty, RegexReplaceTransformFactory.transform(empty, parsed));
        assertEquals("ab", RegexReplaceTransformFactory.transform(input.withField("s", "ax=1b"), parsed)
                .fields().get("result"));
        assertEquals("abc", RegexReplaceTransformFactory.transform(input.withField("s", "abc"), parsed)
                .fields().get("result"));
    }

    @Test
    void rejectsInvalidReferencesAndEscapesBeforeSeeingAnyInput() {
        for (String replacement : List.of("$3", "${secret}", "\\", "$")) {
            config.put("replacement", replacement);
            String message = assertThrows(IllegalArgumentException.class,
                    () -> RegexReplaceConfig.parse(config)).getMessage();
            assertTrue(message.contains("replacement"));
            assertFalse(message.contains("secret"));
        }
        config.put("replacement", "ok").put("replaceAll", "false");
        assertThrows(IllegalArgumentException.class, () -> RegexReplaceConfig.parse(config));
        config.put("replaceAll", true).put("pattern", "[");
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> RegexReplaceConfig.parse(config)).getMessage().contains("pattern"));
    }
}
