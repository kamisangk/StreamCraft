package com.streamcraft.shared.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Set;
import org.junit.jupiter.api.Test;

class RuntimePipelineOperatorContractTest {

    @Test
    void exposesOneCanonicalSetOfSupportedTransformOperators() {
        assertEquals(
                Set.of(
                        "METADATA",
                        "FIELD_MAPPER",
                        "JSON_PATH",
                        "REGEX_EXTRACT",
                        "REGEX_REPLACE",
                        "STRING_PROCESS",
                        "SPLIT",
                        "FILL_NULL",
                        "REDIS_LOOKUP",
                        "SQL_TRANSFORM",
                        "JDBC_LOOKUP",
                        "PUT",
                        "PRUNE",
                        "RENAME",
                        "DESERIALIZE",
                        "SERIALIZE",
                        "FILTER",
                        "GROK",
                        "CAST",
                        "EVAL",
                        "AGGREGATE",
                        "DEDUPLICATE",
                        "LOOKUP_ENRICH",
                        "LOOKUP_JOIN",
                        "STREAM_JOIN",
                        "FLATTEN",
                        "EXPLODE",
                        "DATA_QUALITY",
                        "TIME_DERIVE",
                        "MASK_HASH",
                        "CASE_WHEN",
                        "ROUTE",
                        "CUSTOM_CODE"),
                RuntimePipelineValidationSupport.supportedTransformOperators());
    }
}
