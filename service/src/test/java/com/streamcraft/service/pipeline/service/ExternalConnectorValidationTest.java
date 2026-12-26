package com.streamcraft.service.pipeline.service;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class ExternalConnectorValidationTest {
    private final PipelineDefinitionValidator validator = new PipelineDefinitionValidator(new ObjectMapper());

    private void check(String source, String sourceConfig, String sink, String sinkConfig, boolean testingSource) {
        String definition = """
                {"nodes":[
                  {"id":"in","type":"SOURCE","operator":"%s","config":%s},
                  {"id":"out","type":"SINK","operator":"%s","config":%s}
                ],"edges":[{"id":"edge","sourceNodeId":"in","sourcePortId":"records",
                  "targetNodeId":"out","targetPortId":"records"}]}
                """;
        String valid = definition.formatted(source, sourceConfig, sink, sinkConfig);
        assertDoesNotThrow(() -> validator.validateForSave(valid));
        assertDoesNotThrow(() -> validator.validateForRun(valid));
        String offline = definition.formatted(source, "{\"sampleData\":[\"{}\"]}", sink, "{}");
        assertDoesNotThrow(() -> validator.validateForPreview(offline));
        String invalid = definition.formatted(source, testingSource ? "{}" : sourceConfig,
                sink, testingSource ? sinkConfig : "{}");
        assertThrows(IllegalArgumentException.class, () -> validator.validateForRun(invalid));
    }

    @Test
    void redisSourceValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("REDIS_SOURCE", """
                {"host":"localhost","dataType":"HASH"}
                """, "MYSQL_SINK", """
                {"url":"jdbc:mysql://localhost/shop","table":"orders","fields":["id"]}
                """, true);
    }

    @Test
    void redisSinkValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_SOURCE", """
                {"url":"jdbc:mysql://localhost/shop","tablePath":"orders"}
                """, "REDIS_SINK", """
                {"host":"localhost","dataType":"HASH","key":"user:${id}","expireSeconds":60}
                """, false);
    }

    @Test
    void httpSourceValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("HTTP_SOURCE", """
                {"url":"https://example.com/records","method":"GET","paginationMode":"CURSOR","resultPath":"$.items"}
                """, "MYSQL_SINK", """
                {"url":"jdbc:mysql://localhost/shop","table":"orders","fields":["id"]}
                """, true);
    }

    @Test
    void httpSinkValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_SOURCE", """
                {"url":"jdbc:mysql://localhost/shop","tablePath":"orders"}
                """, "HTTP_SINK", """
                {"url":"https://example.com/records","method":"PATCH","bodyTemplate":{"order":"${id}"},"idempotencyKeyField":"id"}
                """, false);
    }

    @Test
    void postgresqlSourceValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("POSTGRESQL_SOURCE", """
                {"url":"jdbc:postgresql://localhost/shop","tablePath":"public.orders","readMode":"INCREMENTAL","cursorField":"seq","cursorType":"LONG","idField":"id"}
                """, "MYSQL_SINK", """
                {"url":"jdbc:mysql://localhost/shop","table":"orders","fields":["id"]}
                """, true);
    }

    @Test
    void postgresqlSinkValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_SOURCE", """
                {"url":"jdbc:mysql://localhost/shop","tablePath":"orders"}
                """, "POSTGRESQL_SINK", """
                {"url":"jdbc:postgresql://localhost/shop","schema":"public","table":"orders","fields":["id","name"],"primaryKeys":["id"],"enableUpsert":true}
                """, false);
    }

    @Test
    void mysqlCdcSourceValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_CDC_SOURCE", """
                {"hostname":"localhost","database":"sales","table":"orders","username":"cdc","serverId":"5401-5404","startupMode":"INITIAL"}
                """, "MYSQL_SINK", """
                {"url":"jdbc:mysql://localhost/shop","table":"orders","fields":["id"]}
                """, true);
    }

    @Test
    void clickHouseSinkValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_SOURCE", """
                {"url":"jdbc:mysql://localhost/shop","tablePath":"orders"}
                """, "CLICKHOUSE_SINK", """
                {"host":"http://localhost:8123","database":"warehouse","table":"orders","username":"default","bulkSize":20000}
                """, false);
    }

    @Test
    void dorisSinkValidatesRuntimeSettingsAndAllowsOfflinePreview() {
        check("MYSQL_SOURCE", """
                {"url":"jdbc:mysql://localhost/shop","tablePath":"orders"}
                """, "DORIS_SINK", """
                {"fenodes":["localhost:8030"],"database":"warehouse","table":"orders","username":"loader","labelPrefix":"streamcraft"}
                """, false);
    }
}
