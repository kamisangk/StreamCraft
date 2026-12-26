package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.jdbc.PostgresqlConnectorConfig;
import org.junit.jupiter.api.Test;

class PostgresqlSinkContractTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void quotesColumnsAndUsesAllConflictKeysInOneStatement() throws Exception {
        var config = PostgresqlConnectorConfig.parseSink(mapper.readTree("""
                {"url":"jdbc:postgresql://localhost/shop","schema":"public","table":"Order",
                 "fields":["id","tenant","select"],"primaryKeys":["tenant","id"],"enableUpsert":true,
                 "password":" secret ","batchSize":128,"batchIntervalMs":100}
                """));
        assertEquals(" secret ", config.password());
        assertEquals(128, config.batchSize());
        assertEquals(100, config.flushIntervalMillis());
        assertEquals("""
                insert into "public"."Order" ("id", "tenant", "select") values (?, ?, ?) \
                on conflict ("tenant", "id") do update set "select" = excluded."select"
                """.strip(),
                JdbcSinkFactory.postgresqlInsertSql(config));
    }

    @Test
    void insertsByDefaultAndRequiresValidConflictKeysForUpsert() {
        var input = mapper.createObjectNode().put("url", "jdbc:postgresql://localhost/db").put("table", "orders");
        input.putArray("fields").add("id").add("total");
        assertEquals("insert into \"orders\" (\"id\", \"total\") values (?, ?)",
                JdbcSinkFactory.postgresqlInsertSql(PostgresqlConnectorConfig.parseSink(input)));
        input.put("enableUpsert", true);
        assertThrows(IllegalArgumentException.class, () -> PostgresqlConnectorConfig.parseSink(input));
        input.putArray("primaryKeys").add("missing");
        assertThrows(IllegalArgumentException.class, () -> PostgresqlConnectorConfig.parseSink(input));
    }
}
