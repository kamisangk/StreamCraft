package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.SplitConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SplitTransformTest {

    private final ObjectNode config = new ObjectMapper().createObjectNode()
            .put("sourceField", "s").put("delimiter", ".|");

    @Test
    void literalDelimiterPreservesLeadingRepeatedTrailingAndEmptyParts() {
        SplitConfig parsed = SplitConfig.parse(config.put("targetField", "parts"));
        DataEntity input = new DataEntity("id", 23L, Map.of("s", ".|a.|.|b.|"), Map.of("tag", "v"));
        assertEquals(input.withField("parts", List.of("", "a", "", "b", "")),
                SplitTransformFactory.transform(input, parsed));
        assertEquals(List.of(""), SplitTransformFactory.transform(input.withField("s", ""), parsed)
                .fields().get("parts"));
    }

    @Test
    void mapsNamedPartsInOrderFillsShortRowsWithNullAndIgnoresSurplus() {
        config.put("delimiter", " ").putArray("targetFields").add("s").add("parsed.second").add("third");
        SplitConfig parsed = SplitConfig.parse(config);
        DataEntity input = new DataEntity("id", 3L, Map.of("s", "a ", "third", "old"), Map.of());
        assertEquals(input.withField("s", "a").withField("parsed.second", "").withField("third", null),
                SplitTransformFactory.transform(input, parsed));
        assertEquals("a ", input.fields().get("s"));
        assertEquals(input.withField("s", "a").withField("parsed.second", "b").withField("third", "c"),
                SplitTransformFactory.transform(input.withField("s", "a b c d"), parsed));
    }

    @Test
    void skipsMissingAndNullSources() {
        SplitConfig parsed = SplitConfig.parse(config.put("targetField", "parts"));
        DataEntity input = new DataEntity("id", 3L, Map.of(), Map.of());
        assertSame(input, SplitTransformFactory.transform(input, parsed));
        DataEntity nil = input.withField("s", null);
        assertSame(nil, SplitTransformFactory.transform(nil, parsed));
    }

    @Test
    void rejectsMissingAmbiguousAndDuplicateTargetsAndEmptyDelimiter() {
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(config));
        config.put("targetField", "parts").putArray("targetFields").add("x");
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(config));
        config.remove("targetField");
        config.withArray("targetFields").add("x");
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(config));
        config.remove("targetFields");
        config.put("targetField", "parts").put("delimiter", "");
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(config));
    }
}
