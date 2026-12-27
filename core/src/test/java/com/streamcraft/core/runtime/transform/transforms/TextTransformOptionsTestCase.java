package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.pattern.GrokPatternSupport;
import com.streamcraft.shared.transforms.GrokConfig;
import com.streamcraft.shared.transforms.RegexExtractConfig;
import com.streamcraft.shared.transforms.SplitConfig;
import com.streamcraft.shared.transforms.StringProcessConfig;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TextTransformOptionsTestCase {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DataEntity MISSING = new DataEntity("id", 1L, Map.of("out", "old"), Map.of());

    private static DataEntity input(String value) {
        return MISSING.withField("text", value);
    }

    private static ObjectNode grok() {
        return JSON.createObjectNode().put("inputField", "text").put("outputField", "parsed")
                .put("pattern", "^id=%{INT:id}$");
    }

    @Test
    void grokKeepsOldDefaultsAndExtractsNestedOutput() {
        GrokConfig config = GrokConfig.parse(grok());
        var pattern = GrokPatternSupport.compile(config.pattern(), "Grok pattern");
        DataEntity unmatched = input("unknown");
        assertSame(unmatched, GrokTransformFactory.transform(unmatched, config, pattern));
        assertSame(MISSING, GrokTransformFactory.transform(MISSING, config, pattern));
        assertEquals(Map.of("id", "42"), GrokTransformFactory.transform(input("id=42"), config, pattern)
                .fields().get("parsed"));
    }

    @Test
    void grokTreatsMissingInputIndependentlyOfMismatch() {
        GrokConfig strict = GrokConfig.parse(grok().put("ignoreMissingField", false));
        var pattern = GrokPatternSupport.compile(strict.pattern(), "Grok pattern");
        assertThrows(IllegalArgumentException.class, () -> GrokTransformFactory.transform(MISSING, strict, pattern));
        assertThrows(IllegalArgumentException.class, () -> GrokTransformFactory.transform(input(null), strict, pattern));
        GrokConfig fail = GrokConfig.parse(grok().put("onMismatch", "FAIL"));
        assertSame(MISSING, GrokTransformFactory.transform(MISSING, fail, pattern));
        assertThrows(IllegalArgumentException.class, () -> GrokTransformFactory.transform(input("x"), fail, pattern));
    }

    private static ObjectNode regex() {
        ObjectNode config = JSON.createObjectNode().put("sourceField", "text").put("pattern", "id=([0-9]+)(x)?");
        var mappings = config.putArray("mappings");
        mappings.addObject().put("group", 1).put("targetField", "out");
        mappings.addObject().put("group", 2).put("targetField", "meta.suffix");
        return config;
    }

    @Test
    void regexFallbackWritesEveryTargetOnlyWhenTheWholeMatchFails() {
        DataEntity unmatched = input("unknown").withField("meta.suffix", "old");
        assertSame(unmatched, RegexExtractTransformFactory.transform(unmatched, RegexExtractConfig.parse(regex())));
        RegexExtractConfig fallback = RegexExtractConfig.parse(regex().put("onMismatch", "DEFAULT")
                .put("defaultValue", " n/a "));
        DataEntity result = RegexExtractTransformFactory.transform(unmatched, fallback);
        assertEquals(" n/a ", result.fields().get("out"));
        assertEquals(Map.of("suffix", " n/a "), result.fields().get("meta"));
        DataEntity matched = RegexExtractTransformFactory.transform(input("id=42 id=7x"), fallback);
        assertEquals("42", matched.fields().get("out"));
        assertEquals(java.util.Collections.singletonMap("suffix", null), matched.fields().get("meta"));
    }

    @Test
    void regexMissingOrNullInputUsesMismatchPolicy() {
        RegexExtractConfig clear = RegexExtractConfig.parse(regex().put("onMismatch", "SET_NULL"));
        DataEntity result = RegexExtractTransformFactory.transform(MISSING, clear);
        assertTrue(result.fields().containsKey("out"));
        assertNull(result.fields().get("out"));
        RegexExtractConfig fail = RegexExtractConfig.parse(regex().put("onMismatch", "FAIL"));
        assertThrows(IllegalArgumentException.class, () -> RegexExtractTransformFactory.transform(input(null), fail));
        assertThrows(IllegalArgumentException.class, () -> RegexExtractTransformFactory.transform(input("bad"), fail));
    }

    private static ObjectNode split() {
        return JSON.createObjectNode().put("sourceField", "text").put("delimiter", "|").put("targetField", "out");
    }

    @Test
    void splitPreservesTrailingPartsAndLimitsBeforeFiltering() {
        DataEntity source = input(" a | |b|c|");
        assertEquals(List.of(" a ", " ", "b", "c", ""),
                SplitTransformFactory.transform(source, SplitConfig.parse(split())).fields().get("out"));
        ObjectNode config = split().put("limit", 3).put("trim", true).put("ignoreEmpty", true);
        assertEquals(List.of("a", "b|c|"),
                SplitTransformFactory.transform(source, SplitConfig.parse(config)).fields().get("out"));
        config.put("limit", 0);
        assertEquals(List.of("a", "b", "c"),
                SplitTransformFactory.transform(source, SplitConfig.parse(config)).fields().get("out"));
    }

    @Test
    void splitCompactsNamedFieldsAndPadsWithNull() {
        ObjectNode config = split().put("trim", true).put("ignoreEmpty", true);
        config.remove("targetField");
        config.putArray("targetFields").add("first").add("second").add("last");
        DataEntity result = SplitTransformFactory.transform(input(" | a || b |"), SplitConfig.parse(config));
        assertEquals("a", result.fields().get("first"));
        assertEquals("b", result.fields().get("second"));
        assertTrue(result.fields().containsKey("last"));
        assertNull(result.fields().get("last"));
    }

    private static ObjectNode upper() {
        return JSON.createObjectNode().put("sourceField", "text").put("targetField", "out").put("operation", "UPPER");
    }

    @Test
    void stringProcessWritesLiteralFallbackAndStillProcessesNonNullInput() {
        assertSame(MISSING, StringProcessTransformFactory.transform(MISSING, StringProcessConfig.parse(upper())));
        StringProcessConfig fallback = StringProcessConfig.parse(upper().put("onNull", "DEFAULT").put("defaultValue", "n/a"));
        assertEquals("n/a", StringProcessTransformFactory.transform(input(null), fallback).fields().get("out"));
        assertEquals("ABC", StringProcessTransformFactory.transform(input("abc"), fallback).fields().get("out"));
        assertEquals("", StringProcessTransformFactory.transform(input(""), fallback).fields().get("out"));
        StringProcessConfig clear = StringProcessConfig.parse(upper().put("onNull", "SET_NULL"));
        assertNull(StringProcessTransformFactory.transform(MISSING, clear).fields().get("out"));
        StringProcessConfig fail = StringProcessConfig.parse(upper().put("onNull", "FAIL"));
        assertThrows(IllegalArgumentException.class, () -> StringProcessTransformFactory.transform(MISSING, fail));
    }

    @Test
    void rejectsInvalidOptionsAtParseTime() {
        assertThrows(IllegalArgumentException.class, () -> GrokConfig.parse(grok().put("onMismatch", "DEFAULT")));
        assertThrows(IllegalArgumentException.class, () -> GrokConfig.parse(grok().put("ignoreMissingField", "false")));
        assertThrows(IllegalArgumentException.class, () -> RegexExtractConfig.parse(regex().put("onMismatch", "DEFAULT")));
        assertThrows(IllegalArgumentException.class, () -> RegexExtractConfig.parse(regex().put("onMismatch", "bad")));
        assertThrows(IllegalArgumentException.class, () -> StringProcessConfig.parse(upper().put("onNull", "bad")));
        assertThrows(IllegalArgumentException.class,
                () -> StringProcessConfig.parse(upper().put("onNull", "DEFAULT").put("defaultValue", 1)));
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(split().put("limit", -1)));
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(split().put("limit", 2.5)));
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(split().put("trim", "true")));
        assertThrows(IllegalArgumentException.class, () -> SplitConfig.parse(split().put("ignoreEmpty", 1)));
    }
}
