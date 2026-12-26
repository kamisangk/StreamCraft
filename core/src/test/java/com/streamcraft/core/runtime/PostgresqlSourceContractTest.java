package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.shared.jdbc.PostgresqlConnectorConfig;
import java.sql.DriverManager;
import java.util.List;
import org.junit.jupiter.api.Test;

class PostgresqlSourceContractTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void usesBundledDriverAndQuotesCaseSensitiveNamesWithoutMutatingTheDsl() throws Exception {
        var input = mapper.readTree("""
                {"url":"jdbc:postgresql://localhost:5432/shop", "tablePath":"public.Order",
                 "partitionNum":2, "partitionColumn":"Id", "partitionLowerBound":0,
                 "partitionUpperBound":10, "password":" a "}
                """);
        var config = PostgresqlConnectorConfig.parseSource(input);
        assertFalse(input.has("driver"));
        assertTrue(DriverManager.getDriver(config.url()).acceptsURL(config.url()));
        assertEquals("select * from \"public\".\"Order\"", config.resolvedQuery());
        assertEquals(" a ", config.password());
        var splits = JdbcSource.splitPlan(config);
        assertEquals(List.of("0", "5"), splits.stream().map(JdbcSourceSplit::lowerBound).toList());
        assertTrue(splits.get(1).upperInclusive());
    }

    @Test
    void rejectsMalformedConnectionsFieldsAndPartitions() throws Exception {
        var base = mapper.createObjectNode().put("url", "jdbc:postgresql://localhost/shop").put("tablePath", "orders");
        for (var invalid : List.of(base.deepCopy().put("url", "jdbc:mysql://localhost/db"),
                base.deepCopy().put("tablePath", "public..orders"), base.deepCopy().put("idField", "a + b"),
                base.deepCopy().put("partitionNum", 0), base.deepCopy().put("partitionNum", 2),
                base.deepCopy().put("readMode", "INCREMENTAL"))) {
            assertThrows(IllegalArgumentException.class, () -> PostgresqlConnectorConfig.parseSource(invalid));
        }
    }
}
