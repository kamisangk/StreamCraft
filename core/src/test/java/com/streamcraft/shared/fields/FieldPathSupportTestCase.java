package com.streamcraft.shared.fields;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.streamcraft.shared.fields.FieldPathSupport.Lookup;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;

class FieldPathSupportTestCase {

    @Test
    void compiledPathPreservesLiteralPrecedenceAndNullPresenceAfterFlinkSerialization() throws Exception {
        var path = InstantiationUtil.clone(FieldPathSupport.compile("a.b"));
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", Map.of("b", 42));
        fields.put("a.b", null);
        assertEquals(Lookup.found(null), path.lookup(fields));
        assertNull(FieldPathSupport.get(fields, "a.b"));
        fields.remove("a.b");
        assertEquals(42, path.get(fields));
        assertEquals(42, FieldPathSupport.get(fields, "a.b"));
        fields.put("a", Collections.singletonMap("b", null));
        assertEquals(Lookup.found(null), path.lookup(fields));
        fields.put("a", Map.of());
        assertEquals(Lookup.notFound(), path.lookup(fields));
        fields.put("a", 42);
        assertEquals(Lookup.notFound(), path.lookup(fields));
    }

    @Test
    void onlyElasticsearchSourceTraversesEmptySegments() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", Map.of("", Map.of("b", 42)));
        var standard = FieldPathSupport.compile("a..b");
        var source = FieldPathSupport.compileWithEmptySegments("a..b");
        assertNull(FieldPathSupport.get(fields, "a..b"));
        assertEquals(Lookup.notFound(), standard.lookup(fields));
        assertEquals(42, source.get(fields));
        fields.put("a..b", "literal");
        assertEquals("literal", standard.get(fields));
        assertEquals("literal", source.get(fields));
    }
}
