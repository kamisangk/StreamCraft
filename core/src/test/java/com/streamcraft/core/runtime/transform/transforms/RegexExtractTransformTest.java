package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.RegexExtractConfig;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RegexExtractTransformTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void extractsFirstMatchFromOriginalSourceAndPreservesMetadata() throws Exception {
        RegexExtractConfig config = RegexExtractConfig.parse(mapper.readTree("""
                {"sourceField":"log.text","pattern":"([a-z]+)=([0-9]+)(!)?","mappings":[
                  {"group":2,"targetField":"log.text"},{"group":1,"targetField":"parsed.key"},
                  {"group":0,"targetField":"match"},{"group":3,"targetField":"optional"}]}
                """));
        DataEntity input = new DataEntity("id", 7L, Map.of("log", Map.of("text", "#id=12 id=99!")),
                Map.of("trace", "abc"));
        DataEntity output = RegexExtractTransformFactory.transform(input, config);

        assertEquals(Map.of("text", "12"), output.fields().get("log"));
        assertEquals(Map.of("key", "id"), output.fields().get("parsed"));
        assertEquals("id=12", output.fields().get("match"));
        assertTrue(output.fields().containsKey("optional"));
        assertNull(output.fields().get("optional"));
        assertEquals(Map.of("text", "#id=12 id=99!"), input.fields().get("log"));
        assertEquals(input.id(), output.id());
        assertEquals(input.timestamp(), output.timestamp());
        assertEquals(input.headers(), output.headers());
    }

    @Test
    void leavesMissingNullAndUnmatchedRecordsAlone() throws Exception {
        RegexExtractConfig config = RegexExtractConfig.parse(mapper.readTree("""
                {"sourceField":"s","pattern":"([0-9]+)","mappings":[{"group":1,"targetField":"out"}]}
                """));
        DataEntity input = new DataEntity("id", 1L, Map.of("out", "old"), Map.of());
        assertSame(input, RegexExtractTransformFactory.transform(input, config));
        DataEntity empty = input.withField("s", null);
        assertSame(empty, RegexExtractTransformFactory.transform(empty, config));
        DataEntity unmatched = input.withField("s", "abc");
        assertSame(unmatched, RegexExtractTransformFactory.transform(unmatched, config));
    }

    @Test
    void rejectsInvalidGroupsDuplicateTargetsAndMalformedPatternsWithoutEchoingInput() {
        ObjectNode config = mapper.createObjectNode().put("sourceField", "s").put("pattern", "(x)");
        ObjectNode mapping = config.putArray("mappings").addObject().put("targetField", "x");
        for (int group : new int[] {-1, 2}) {
            mapping.put("group", group);
            assertTrue(assertThrows(IllegalArgumentException.class,
                    () -> RegexExtractConfig.parse(config)).getMessage().contains("mappings[0].group"));
        }
        mapping.put("group", "1");
        assertThrows(IllegalArgumentException.class, () -> RegexExtractConfig.parse(config));
        mapping.put("group", 1);
        config.withArray("mappings").add(mapping.deepCopy());
        assertThrows(IllegalArgumentException.class, () -> RegexExtractConfig.parse(config));
        config.put("pattern", "private[");
        String message = assertThrows(IllegalArgumentException.class, () -> RegexExtractConfig.parse(config)).getMessage();
        assertTrue(message.contains("pattern"));
        assertFalse(message.contains("private"));
    }
}
