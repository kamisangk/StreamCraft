package com.streamcraft.shared.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.shared.validation.PipelineNodeConfigValidationSupport;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JdbcOptionsTestCase {
    private final ObjectMapper mapper = new ObjectMapper();

    private ObjectNode base() {
        ObjectNode input = mapper.createObjectNode().put("url", "jdbc:mysql://localhost/db")
                .put("driver", "com.mysql.cj.jdbc.Driver").put("tablePath", "orders").put("table", "orders");
        input.putArray("fields").add("id").add("name");
        input.putArray("primaryKeys").add("id");
        input.putArray("keyFields").add("id");
        return input;
    }

    @Test
    void preservesDriverOptionsAndPrefersExplicitWriteModeAcrossDialects() {
        ObjectNode mysql = base().put("fetchSize", 27).put("pageSize", 2).put("connectionTimeoutMs", 1201)
                .put("queryTimeoutSeconds", 3).put("maxRetries", 1).put("retryBackoffMillis", 9)
                .put("writeMode", "UPSERT").put("enableUpsert", false);
        mysql.putObject("connectionProperties").put("ssl", true).put("socketTimeout", 6);
        mysql.putObject("fieldMappings").put("name", "customer.name");
        ObjectNode pg = mysql.deepCopy().put("url", "jdbc:postgresql://localhost/db");
        var options = new JdbcOptions(1201, 3, Map.of("ssl", "true", "socketTimeout", "6"), 1, 9);
        for (var source : List.of(JdbcSourceConfigParser.parse(mysql, IllegalArgumentException::new),
                MysqlConnectorConfig.parseSource(mysql, IllegalArgumentException::new),
                PostgresqlConnectorConfig.parseSource(pg))) {
            assertEquals(options, source.options());
            assertEquals(2, source.pageSize());
            assertEquals(27, source.fetchSize());
        }
        for (var sink : List.of(JdbcSinkConfigParser.parse(mysql, IllegalArgumentException::new),
                MysqlConnectorConfig.parseSink(mysql, IllegalArgumentException::new),
                PostgresqlConnectorConfig.parseSink(pg))) {
            assertEquals(options, sink.options());
            assertEquals(JdbcSinkConfig.WriteMode.UPSERT, sink.writeMode());
            assertEquals(Map.of("name", "customer.name"), sink.fieldMappings());
        }
        mysql.put("writeMode", "INSERT").put("enableUpsert", true);
        assertEquals(JdbcSinkConfig.WriteMode.INSERT,
                MysqlConnectorConfig.parseSink(mysql, IllegalArgumentException::new).writeMode());
        mysql.remove("writeMode");
        assertEquals(JdbcSinkConfig.WriteMode.UPSERT,
                JdbcSinkConfigParser.parse(mysql, IllegalArgumentException::new).writeMode());
    }

    @Test
    void rejectsUnkeyedMutationsAndRequiresUpdateValuesButAllowsKeyOnlyDeletes() {
        for (String mode : List.of("UPDATE", "DELETE")) {
            ObjectNode input = base().put("writeMode", mode);
            input.remove(List.of("keyFields", "primaryKeys"));
            assertThrows(IllegalArgumentException.class,
                    () -> JdbcSinkConfigParser.parse(input, IllegalArgumentException::new));
            assertThrows(IllegalArgumentException.class,
                    () -> MysqlConnectorConfig.parseSink(input, IllegalArgumentException::new));
            input.put("url", "jdbc:postgresql://localhost/db");
            assertThrows(IllegalArgumentException.class, () -> PostgresqlConnectorConfig.parseSink(input));
        }
        var keyOnly = base().put("writeMode", "UPDATE");
        keyOnly.putArray("fields").add("id");
        assertThrows(IllegalArgumentException.class,
                () -> JdbcSinkConfigParser.parse(keyOnly, IllegalArgumentException::new));
        assertEquals(JdbcSinkConfig.WriteMode.DELETE,
                JdbcSinkConfigParser.parse(keyOnly.put("writeMode", "DELETE"), IllegalArgumentException::new).writeMode());
    }

    @Test
    void preservesLegacyPageBoundsAndValidatesNewSettingsThroughSharedEntryPoints() {
        var defaults = JdbcSourceConfigParser.parse(base().put("fetchSize", 1200), IllegalArgumentException::new);
        assertEquals(1024, defaults.pageSize());
        assertEquals(new JdbcOptions(10_000, 0, Map.of(), 0, 500), defaults.options());
        for (var invalid : List.of(base().put("connectionTimeoutMs", -1), base().put("queryTimeoutSeconds", 1.5),
                base().put("maxRetries", -1), base().put("retryBackoffMillis", 1L << 32),
                base().put("connectionProperties", "{\"Password\":\"redacted\"}"),
                base().put("connectionProperties", "{\"ssl\":[]}"), base().put("connectionProperties", "[]"))) {
            for (String dialect : List.of("JDBC", "MYSQL", "POSTGRESQL")) {
                if (dialect.equals("POSTGRESQL")) invalid.put("url", "jdbc:postgresql://localhost/db");
                var failure = assertThrows(IllegalArgumentException.class, () -> PipelineNodeConfigValidationSupport
                        .validateSourceConfig(dialect + "_SOURCE", invalid,
                                issue -> new IllegalArgumentException(issue.defaultMessage())));
                assertFalse(failure.getMessage().contains("redacted"));
                assertThrows(IllegalArgumentException.class, () -> PipelineNodeConfigValidationSupport
                        .validateSinkConfig(dialect + "_SINK", invalid,
                                issue -> new IllegalArgumentException(issue.defaultMessage())));
            }
        }
        for (int size : List.of(0, 1025)) {
            assertThrows(IllegalArgumentException.class,
                    () -> JdbcSourceConfigParser.parse(base().put("pageSize", size), IllegalArgumentException::new));
        }
        for (String mapping : List.of("[]", "{\"unknown\":\"name\"}", "{\"name\":7}", "{\"name\":\"x..y\"}")) {
            assertThrows(IllegalArgumentException.class,
                    () -> JdbcSinkConfigParser.parse(base().put("fieldMappings", mapping), IllegalArgumentException::new));
        }
    }
}
