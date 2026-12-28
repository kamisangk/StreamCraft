package com.streamcraft.service.pipeline.service;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class PipelineValidationStageTestCase {
    private final PipelineDefinitionValidator validator = new PipelineDefinitionValidator(new ObjectMapper());

    @ParameterizedTest
    @CsvSource({"FILTER,onError", "DESERIALIZE,onError", "GROK,onMismatch", "GROK,ignoreMissingField",
            "CAST,onError", "CAST,dateFormat", "SERIALIZE,ignoreNullFields", "SERIALIZE,dateFormat"})
    void legacyDraftDefersIncompleteConfigUntilOptionIsPresent(String operator, String option) {
        String draft = """
                {"nodes":[{"id":"t","type":"TRANSFORM","operator":"%s","config":{%s}}],"edges":[]}
                """;
        assertDoesNotThrow(() -> validator.validateForSave(draft.formatted(operator, "")));
        assertThrows(IllegalArgumentException.class,
                () -> validator.validateForSave(draft.formatted(operator, "\"" + option + "\":null")));
    }

    @Test
    void onlyAnExactlyOnceRunRequiresAPipelineIdAndClaim() {
        String pipeline = """
                {"pipelineId":"%s","nodes":[
                  {"id":"in","type":"SOURCE","operator":"MYSQL_SOURCE","config":{
                    "url":"jdbc:mysql://localhost/shop","tablePath":"shop.input","sampleData":["{}"]}},
                  {"id":"out","type":"SINK","operator":"KAFKA_SINK","config":{
                    "bootstrapServers":"localhost:9092","topic":"output","authType":"NONE","format":"JSON","deliveryGuarantee":"%s"}}
                ],"edges":[{"sourceNodeId":"in","sourcePortId":"records","targetNodeId":"out","targetPortId":"records"}]}
                """;
        String draft = pipeline.formatted("", "EXACTLY_ONCE");
        assertDoesNotThrow(() -> validator.validateForSave(draft));
        assertDoesNotThrow(() -> validator.validateForPreview(draft));
        var error = assertThrows(IllegalArgumentException.class, () -> validator.validateForRun(draft));
        assertTrue(error.getMessage().contains("pipelineId"));
        assertTrue(validator.validateForRun(pipeline.formatted("orders", "EXACTLY_ONCE")));
        assertFalse(validator.validateForRun(pipeline.formatted("", "AT_LEAST_ONCE")));
    }
}
