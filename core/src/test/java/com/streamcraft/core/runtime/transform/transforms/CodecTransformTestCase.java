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
import com.streamcraft.shared.transforms.CodecTransformConfig;
import com.streamcraft.shared.transforms.CodecTransformConfig.OnError;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.junit.jupiter.api.Test;

class CodecTransformTestCase {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void castKeepsLegacyConversionsAndAppliesTypedFallbackOnlyOnErrors() {
        ObjectNode config = JSON.createObjectNode().put("targetType", "INT");
        DataEntity invalid = input("private-value").withField("out", 1);
        assertSame(invalid, cast(invalid, config));
        assertEquals(2, cast(input("2.75"), config).fields().get("out"));
        assertEquals(false, cast(invalid, config.deepCopy().put("targetType", "BOOLEAN")).fields().get("out"));
        assertNull(cast(invalid, config.put("onError", "SET_NULL")).fields().get("out"));
        config.put("onError", "USE_DEFAULT").put("defaultValue", "9");
        assertEquals(9, cast(invalid, config).fields().get("out"));
        assertEquals(3, cast(input("3"), config).fields().get("out"));
        config.put("onError", "FAIL");
        var error = assertThrows(IllegalArgumentException.class, () -> cast(invalid, config));
        assertFalse(error.getMessage().contains("private-value"));
        DataEntity missing = invalid.withoutField("in");
        assertSame(missing, cast(missing, config));
        DataEntity empty = invalid.withField("in", null);
        assertSame(empty, cast(empty, config));
    }

    @Test
    void dateCastRejectsImpossibleDatesAndTrailingInputAndParsesDefaultsInUtc() {
        ObjectNode config = JSON.createObjectNode().put("targetType", "DATE").put("onError", "FAIL");
        Date leapDay = Date.from(Instant.parse("2024-02-29T00:00:00Z"));
        assertEquals(leapDay, cast(input("2024-02-29"), config).fields().get("out"));
        assertThrows(IllegalArgumentException.class, () -> cast(input("2023-02-29"), config));
        assertThrows(IllegalArgumentException.class, () -> cast(input("2024-02-29x"), config));
        config.put("dateFormat", "dd/MM/yyyy").put("onError", "USE_DEFAULT").put("defaultValue", "29/02/2024");
        assertEquals(leapDay, cast(input("bad"), config).fields().get("out"));
        assertEquals(new Date(0), cast(input("01/01/1970"), config).fields().get("out"));
    }

    @Test
    void deserializeHandlesExceptionsAndRejectedShapesForAllFormats() {
        assertEquals(OnError.KEEP_ORIGINAL, CodecTransformConfig.parseDeserialize(JSON.createObjectNode()));
        for (var entry : Map.of("JSON", "{bad", "CSV", "one,two", "KV", "bad", "XML", "<r><v x='1'/></r>").entrySet()) {
            DataEntity invalid = input(entry.getValue()).withField("out", "old");
            assertSame(invalid, deserialize(invalid, entry.getKey(), OnError.KEEP_ORIGINAL));
            DataEntity result = deserialize(invalid, entry.getKey(), OnError.SET_NULL);
            assertTrue(result.fields().containsKey("out"));
            assertNull(result.fields().get("out"));
            assertThrows(IllegalArgumentException.class, () -> deserialize(invalid, entry.getKey(), OnError.FAIL));
        }
        assertThrows(IllegalArgumentException.class, () -> deserialize(input("[]"), "JSON", OnError.FAIL));
        assertEquals(Map.of("a", 2), deserialize(input("{\"a\":2}"), "JSON", OnError.FAIL).fields().get("out"));
    }

    @Test
    void serializeFormatsCastDatesAndOmitsNullsInNestedAndTopLevelFields() {
        ObjectNode config = JSON.createObjectNode().put("targetType", "DATE");
        DataEntity record = cast(input("2024-02-29"), config).withField("empty", null);
        ObjectNode options = JSON.createObjectNode().put("targetField", "result")
                .put("dateFormat", "dd/MM/yyyy").put("ignoreNullFields", true);
        options.putArray("sourceFields").add("empty").add("out");
        assertEquals("{\"out\":\"29/02/2024\"}", serialize(record, options));
        assertEquals("29/02/2024", serialize(record, options.put("format", "CSV")));
        DataEntity nested = input(record.withoutField("in").fields());
        options.putArray("sourceFields").add("in");
        assertEquals("{\"in\":{\"out\":\"29/02/2024\"}}", serialize(nested, options.put("format", "JSON")));
        assertEquals("out=29/02/2024", serialize(nested, options.put("format", "KV")));
        assertEquals("<in><out>29/02/2024</out></in>", serialize(nested, options.put("format", "XML")));
        assertTrue(record.fields().containsKey("empty"));
    }

    @Test
    void serializeDefaultsKeepNullsAndNumericJsonDates() {
        ObjectNode options = JSON.createObjectNode().put("targetField", "result");
        options.putArray("sourceFields").add("empty").add("in").add("missing");
        assertEquals("{\"empty\":null,\"in\":0}", serialize(input(new Date(0)).withField("empty", null), options));
        assertEquals("null,5", serialize(input(5).withField("empty", null), options.put("format", "CSV")));
    }

    @Test
    void rejectsInvalidOptionsBeforeProcessing() {
        ObjectNode config = JSON.createObjectNode().put("onError", "unknown");
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseCast(config));
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseDeserialize(config));
        config.put("onError", "USE_DEFAULT").put("targetType", "INT");
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseDeserialize(config));
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseCast(config));
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseCast(config.put("defaultValue", "x")));
        ObjectNode date = JSON.createObjectNode().put("targetType", "DATE").put("dateFormat", "yyyy'");
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseCast(date));
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseSerialize(date));
        assertThrows(IllegalArgumentException.class, () -> CodecTransformConfig.parseSerialize(
                JSON.createObjectNode().put("ignoreNullFields", "false")));
    }

    private static DataEntity input(Object value) {
        return new DataEntity("id", 0L, Map.of("in", value), Map.of());
    }

    private static DataEntity cast(DataEntity entity, ObjectNode config) {
        return CastTransformFactory.map(entity, "in", "out", CodecTransformConfig.parseCast(config));
    }

    private static DataEntity deserialize(DataEntity entity, String format, OnError policy) {
        return DeserializeTransformFactory.map(entity, "in", "out", format, List.of("name"), ",", policy);
    }

    private static Object serialize(DataEntity entity, ObjectNode config) {
        var transform = new SerializeTransformFactory.SerializeFields(config);
        transform.open(DefaultOpenContext.INSTANCE);
        return transform.map(entity).fields().get("result");
    }
}
