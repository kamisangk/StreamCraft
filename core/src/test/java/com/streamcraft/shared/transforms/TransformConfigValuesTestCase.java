package com.streamcraft.shared.transforms;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.shared.aggregation.AggregateConfigParser;
import com.streamcraft.shared.dataquality.DataQualityConfigParser;
import com.streamcraft.shared.deduplication.DeduplicateConfigParser;
import com.streamcraft.shared.streamjoin.StreamJoinConfig;
import com.streamcraft.shared.streamjoin.StreamJoinConfigParser;
import java.util.List;
import org.junit.jupiter.api.Test;

class TransformConfigValuesTestCase {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void readsTrimmedValuesAndDefaultsOnlyForMissingOrNullFields() throws Exception {
        var config = mapper.readTree("""
                {"leftKeyField":" id ","rightKeyField":"x","targetField":"out","joinType":" inner ",
                 "windowAfter":" +7 ","watermarkDelay":null,"overwriteTargetField":"true"}
                """);
        var join = StreamJoinConfigParser.parse(config, IllegalArgumentException::new);
        assertEquals("id", join.leftKeyField());
        assertEquals(StreamJoinConfig.JoinType.INNER, join.joinType());
        assertEquals(7L, join.windowAfter());
        assertEquals(0L, join.windowBefore());
        assertEquals(30L, join.watermarkDelay());
        assertTrue(join.overwriteTargetField());
    }

    @Test
    void distinguishesBlankOptionalNumbersFromInvalidIntegers() throws Exception {
        ObjectNode config = mapper.readValue("""
                {"keyFields":[" id ",null," ",7,"id"],"ttlSeconds":" 30 ","windowSeconds":" "}
                """, ObjectNode.class);
        var dedup = DeduplicateConfigParser.parse(config, IllegalArgumentException::new);
        assertEquals(List.of("id", "7", "id"), dedup.keyFields());
        assertNull(dedup.windowSeconds());
        for (String invalid : List.of("\" \"", "1.5", "9223372036854775808", "false")) {
            config.set("idleTimeoutSeconds", mapper.readTree(invalid));
            assertThrows(IllegalArgumentException.class, () -> DeduplicateConfigParser.parseValidated(config, error -> {
                assertEquals("pipeline.validation.deduplicate.integerRequired", error.messageKey());
                assertArrayEquals(new Object[] {"idleTimeoutSeconds"}, error.args());
                return new IllegalArgumentException(error.defaultMessage());
            }));
        }
    }

    @Test
    void preservesEnumErrorSpellingAndNullableRuleTypeParameter() throws Exception {
        var config = mapper.readTree("""
                {"rules":[{"field":"id","ruleType":"not_null","valueType":" "}]}
                """);
        var quality = DataQualityConfigParser.parse(config, IllegalArgumentException::new);
        assertNull(quality.rules().get(0).valueType());
        var invalid = mapper.createObjectNode().put("mode", " UnKnown ");
        var exception = assertThrows(IllegalArgumentException.class,
                () -> AggregateConfigParser.parseValidated(invalid, error -> {
                    assertEquals("pipeline.validation.aggregate.unsupportedValue", error.messageKey());
                    assertArrayEquals(new Object[] {"mode", "UnKnown"}, error.args());
                    return new IllegalArgumentException(error.defaultMessage());
                }));
        assertEquals("Aggregate config mode has unsupported value: UnKnown", exception.getMessage());
    }
}
