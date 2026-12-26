package com.streamcraft.service.pipeline.service;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class RecordTransformValidationTest {
    private final PipelineDefinitionValidator validator = new PipelineDefinitionValidator(new ObjectMapper());

    static Stream<Arguments> configurations() {
        return Stream.of(
                // Operator and a valid configuration for all three entry points.
                Arguments.of("METADATA", """
                        {"mappings":[{"source":"ID","targetField":"eventId"},
                                     {"source":"TIMESTAMP","targetField":"eventTime"},
                                     {"source":"HEADER","headerKey":"topic","targetField":"kafka.topic"}],
                         "onMissingField":"SKIP"}
                        """),
                Arguments.of("FIELD_MAPPER", """
                        {"mappings":[{"source":"user.id","target":"user_id"}],"keepUnmappedFields":false,"onMissingField":"SET_NULL"}
                        """),
                Arguments.of("JSON_PATH", """
                        {"sourceField":"payload","mappings":[{"path":"$.order.id","targetField":"order_id"}],"ignoreMissingPath":true}
                        """),
                Arguments.of("REGEX_EXTRACT", """
                        {"sourceField":"message","pattern":"id=([0-9]+)","mappings":[{"group":1,"targetField":"id"}]}
                        """),
                Arguments.of("REGEX_REPLACE", """
                        {"sourceField":"message","targetField":"clean","pattern":"[0-9]+","replacement":"#","replaceAll":true}
                        """),
                Arguments.of("STRING_PROCESS", """
                        {"sourceField":"name","targetField":"clean","operation":"TRIM","start":0,"length":8,"pad":"0","fields":["surname"],"separator":" "}
                        """),
                Arguments.of("SPLIT", """
                        {"sourceField":"message","delimiter":",","targetField":"parts"}
                        """),
                Arguments.of("FILL_NULL", """
                        {"rules":[{"field":"name","value":"unknown"}],"fillMissing":true,"fillEmptyString":false}
                        """),
                Arguments.of("REDIS_LOOKUP", """
                        {"host":"localhost","dataType":"HASH","key":"user:${id}","valueField":"profile","joinType":"INNER"}
                        """),
                Arguments.of("SQL_TRANSFORM", """
                        {"query":"SELECT id, UPPER(name) AS display_name FROM input WHERE id > 0"}
                        """),
                Arguments.of("JDBC_LOOKUP", """
                        {"url":"jdbc:mysql://localhost:3306/shop","driver":"","username":"","password":"","tablePath":"customers","keyMappings":[{"source":"user_id","column":"id"}],"fields":[{"column":"name","targetField":"user_name"}],"joinType":"LEFT","cacheEnabled":true,"cacheMaxSize":1000,"cacheTtlMs":60000,"timeoutMs":5000,"maxRetries":0,"onError":"FAIL"}
                        """));
    }

    @ParameterizedTest
    @MethodSource("configurations")
    void validatesSettingsAndRecordPorts(String operator, String config) {
        String pipeline = """
                {"nodes":[
                  {"id":"in","type":"SOURCE","operator":"MYSQL_SOURCE","config":{
                    "url":"jdbc:mysql://localhost/shop","tablePath":"shop.input","sampleData":["{}"]}},
                  {"id":"map","type":"TRANSFORM","operator":"%s","config":%s},
                  {"id":"out","type":"SINK","operator":"MYSQL_SINK","config":{
                    "url":"jdbc:mysql://localhost/shop","table":"orders","fields":["id"]}}
                ],"edges":[{"id":"a","sourceNodeId":"in","sourcePortId":"records",
                    "targetNodeId":"map","targetPortId":"records"},
                    {"id":"b","sourceNodeId":"map","sourcePortId":"records",
                    "targetNodeId":"out","targetPortId":"records"}]}
                """;
        String valid = pipeline.formatted(operator, config);
        String invalid = pipeline.formatted(operator, "{}");
        assertDoesNotThrow(() -> validator.validateForSave(valid));
        assertDoesNotThrow(() -> validator.validateForRun(valid));
        assertDoesNotThrow(() -> validator.validateForPreview(valid));
        assertThrows(IllegalArgumentException.class, () -> validator.validateForSave(invalid));
        assertThrows(IllegalArgumentException.class, () -> validator.validateForRun(invalid));
        assertThrows(IllegalArgumentException.class, () -> validator.validateForPreview(invalid));
    }
}
