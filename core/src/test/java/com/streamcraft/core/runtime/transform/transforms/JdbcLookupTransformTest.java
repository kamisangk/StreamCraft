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
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.core.runtime.ExecutionMode;
import com.streamcraft.core.runtime.transform.TransformOperatorFactory;
import com.streamcraft.core.runtime.transform.transforms.JdbcLookupTransformFactory.LookupFunction;
import com.streamcraft.shared.port.RuntimePortContract;
import com.streamcraft.shared.transforms.JdbcLookupConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcLookupTransformTest {

    private Connection database;
    private ObjectNode config;
    private LookupFunction function;

    @BeforeEach
    void setUp() throws Exception {
        String url = "jdbc:h2:mem:lookup_" + UUID.randomUUID();
        database = DriverManager.getConnection(url, "sa", "secret");
        execute("CREATE TABLE connections_seen (marker INT)");
        execute("CREATE TABLE customers (tenant INT, code VARCHAR, display_name VARCHAR, points INT)");
        execute("INSERT INTO customers VALUES (1, 'A', 'Alice', 0), (2, 'A', 'Alex', NULL), (1, 'B', 'Bob', 3)");
        config = (ObjectNode) new ObjectMapper().readTree("""
                {"username":"sa", "password":"secret", "tablePath":"public.customers",
                 "keyMappings":[{"source":"account.tenant","column":"tenant"},{"source":"code","column":"code"}],
                 "fields":[{"column":"display_name","targetField":"profile.name"},
                           {"column":"points","targetField":"score"}]}
                """);
        // INIT counts even connections closed before the assertion (e.g. failed statement preparation).
        config.put("url", url + ";INIT=INSERT INTO connections_seen VALUES (1)");
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (function != null) {
            function.close();
        }
        database.close();
    }

    @Test
    void validatesDefaultsIdentifiersAndOptionsWithoutLeakingCredentials() {
        JdbcLookupConfig parsed = JdbcLookupConfig.parse(config);
        assertEquals(JdbcLookupConfig.JoinType.LEFT, parsed.joinType());
        assertEquals(JdbcLookupConfig.OnError.FAIL, parsed.onError());
        assertTrue(parsed.cacheEnabled());
        assertEquals(1000, parsed.cacheMaxSize());
        assertEquals(60_000L, parsed.cacheTtlMs());
        assertEquals(5000, parsed.timeoutMs());
        assertEquals(0, parsed.maxRetries());
        assertFalse(parsed.toString().contains("secret"));
        assertInvalid(config.deepCopy().put("url", "secret"), "url");
        assertInvalid(config.deepCopy().put("tablePath", "customers; DROP TABLE secret"), "tablePath");
        assertInvalid(config.deepCopy().put("tablePath", "db..customers"), "tablePath");
        for (String list : List.of("keyMappings", "fields")) {
            ObjectNode invalid = config.deepCopy();
            ((ObjectNode) invalid.path(list).get(0)).put("column", "secret + 1");
            assertInvalid(invalid, list + "[0].column");
            invalid.putArray(list);
            assertInvalid(invalid, list);
        }
        for (String option : List.of("cacheMaxSize", "cacheTtlMs", "timeoutMs")) {
            assertInvalid(config.deepCopy().put(option, 0), option);
            assertInvalid(config.deepCopy().put(option, 0.5), option);
        }
        assertInvalid(config.deepCopy().put("maxRetries", -1), "maxRetries");
        assertInvalid(config.deepCopy().put("cacheEnabled", "true"), "cacheEnabled");
        assertInvalid(config.deepCopy().put("joinType", "secret"), "joinType");
        assertInvalid(config.deepCopy().put("onError", "secret"), "onError");
    }

    @Test
    void bindsCompositeKeysPreservesMetadataAndHandlesLeftMisses() throws SQLException {
        open();
        DataEntity input = entity(1, "A");
        DataEntity output = apply(input).get(0);
        assertEquals(Map.of("name", "Alice"), output.fields().get("profile"));
        assertEquals(0, output.fields().get("score"));
        assertEquals(input.id(), output.id());
        assertEquals(input.timestamp(), output.timestamp());
        assertEquals(input.headers(), output.headers());
        assertFalse(input.fields().containsKey("profile"));
        DataEntity second = apply(entity(2, "A")).get(0);
        assertEquals(Map.of("name", "Alex"), second.fields().get("profile"));
        assertTrue(second.fields().containsKey("score"));
        assertNull(second.fields().get("score"));
        DataEntity miss = entity(1, "' OR '1'='1");
        assertSame(miss, apply(miss).get(0));
        assertEquals(1, connectionCount());
        assertEquals(2, sessionCount());
        function.close();
        assertEquals(1, sessionCount());
    }

    @Test
    void innerSkipsMissingAndNullKeysAndDropsDatabaseMisses() throws SQLException {
        config.put("joinType", "INNER").put("driver", "org.h2.Driver");
        open();
        assertTrue(apply(entity(1, "A").withoutField("code")).isEmpty());
        assertTrue(apply(entity(1, "A").withField("code", null)).isEmpty());
        assertEquals(0, connectionCount());
        assertTrue(apply(entity(1, "missing")).isEmpty());
        assertEquals(3, apply(entity(1, "B")).get(0).fields().get("score"));
    }

    @Test
    void cacheEvictsLeastRecentlyUsedKeyAndCachesMisses() throws SQLException {
        config.put("cacheMaxSize", 2);
        open();
        DataEntity a = entity(1, "A");
        DataEntity b = entity(1, "B");
        DataEntity c = entity(1, "C");
        apply(a);
        apply(b);
        execute("UPDATE customers SET points = 42");
        assertEquals(0, apply(a).get(0).fields().get("score"));
        assertSame(c, apply(c).get(0));
        execute("INSERT INTO customers VALUES (1, 'C', 'Carol', 4)");
        assertSame(c, apply(c).get(0));
        assertEquals(42, apply(b).get(0).fields().get("score"));
    }

    @Test
    void cacheExpiresAfterTtl() throws Exception {
        config.put("cacheTtlMs", 5);
        open();
        apply(entity(1, "A"));
        execute("UPDATE customers SET points = 42");
        Thread.sleep(20);
        assertEquals(42, apply(entity(1, "A")).get(0).fields().get("score"));
    }

    @Test
    void disablingCacheReadsChangesImmediately() throws SQLException {
        config.put("cacheEnabled", false);
        open();
        apply(entity(1, "A"));
        execute("UPDATE customers SET points = 42");
        assertEquals(42, apply(entity(1, "A")).get(0).fields().get("score"));
    }

    @Test
    void retriesWithFreshConnectionsAndRedactsFailure() throws SQLException {
        config.put("tablePath", "missing_secret").put("maxRetries", 1);
        open();
        IllegalStateException failure = assertThrows(IllegalStateException.class, () -> apply(entity(1, "A")));
        assertFalse(failure.getMessage().contains("secret"));
        assertNull(failure.getCause());
        assertEquals(2, connectionCount());
        assertEquals(1, sessionCount());
    }

    @Test
    void keepOriginalSurvivesFailedPreparationAndRecoversOnNextRecord() throws SQLException {
        config.put("joinType", "INNER").put("onError", "KEEP_ORIGINAL");
        execute("ALTER TABLE customers RENAME TO unavailable");
        open();
        DataEntity input = entity(1, "A");
        assertSame(input, apply(input).get(0));
        assertEquals(1, sessionCount());
        execute("ALTER TABLE unavailable RENAME TO customers");
        assertEquals(0, apply(input).get(0).fields().get("score"));
    }

    @Test
    void previewReturnsOriginalStreamWithoutAnyConnections() throws Exception {
        try (StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            DataStream<DataEntity> input = env.fromData(entity(1, "A"));
            for (String joinType : List.of("LEFT", "INNER")) {
                config.put("joinType", joinType);
                PipelineNode node = new PipelineNode("lookup", "lookup", PipelineNodeType.TRANSFORM,
                        PipelineOperator.JDBC_LOOKUP, config);
                var outputs = new TransformOperatorFactory().apply(
                        Map.of(RuntimePortContract.RECORDS_PORT, input), node, ExecutionMode.PREVIEW);
                assertSame(input, outputs.streamsByPort().get(RuntimePortContract.RECORDS_PORT));
            }
        }
        assertEquals(0, connectionCount());
    }

    private static void assertInvalid(ObjectNode invalid, String field) {
        var error = assertThrows(IllegalArgumentException.class, () -> JdbcLookupConfig.parse(invalid));
        assertTrue(error.getMessage().contains(field));
        assertFalse(error.getMessage().contains("secret"));
    }

    private void open() {
        function = new LookupFunction(JdbcLookupConfig.parse(config));
        function.open(DefaultOpenContext.INSTANCE);
    }

    private static DataEntity entity(int tenant, String code) {
        return new DataEntity("id", 42L, Map.of("account", Map.of("tenant", tenant), "code", code), Map.of("k", "v"));
    }

    private List<DataEntity> apply(DataEntity input) {
        List<DataEntity> results = new ArrayList<>();
        function.flatMap(input, new ListCollector<>(results));
        return results;
    }

    private void execute(String sql) throws SQLException {
        try (Statement statement = database.createStatement()) {
            statement.execute(sql);
        }
    }

    private int connectionCount() throws SQLException {
        return count("SELECT COUNT(*) FROM connections_seen");
    }

    private int sessionCount() throws SQLException {
        return count("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS");
    }

    private int count(String sql) throws SQLException {
        try (Statement statement = database.createStatement(); ResultSet rows = statement.executeQuery(sql)) {
            rows.next();
            return rows.getInt(1);
        }
    }
}
