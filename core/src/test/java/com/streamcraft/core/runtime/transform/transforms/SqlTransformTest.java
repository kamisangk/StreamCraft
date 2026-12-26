package com.streamcraft.core.runtime.transform.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.transforms.SqlTransformConfig;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.util.InstantiationUtil;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;

class SqlTransformTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void projectsMatchingRecordsAfterFlinkSerializationAndKeepsMetadata() throws Exception {
        var config = parse("""
                SELECT input.id AS orderId, ROUND(price * count, 2) AS amount,
                       CASE WHEN count >= 2 THEN 'bundle' ELSE 'single' END AS kind,
                       UPPER(TRIM(customer.name)) label
                  FROM input WHERE enabled AND count > 0
                """);
        var operator = InstantiationUtil.clone(new SqlTransformFactory.ProjectRows(config));
        operator.open(DefaultOpenContext.INSTANCE);
        List<DataEntity> results = new ArrayList<>();
        var output = new ListCollector<>(results);
        var record = new DataEntity("message-1", 123L, Map.of("id", 7, "price", 1.125, "count", 3,
                "enabled", true, "customer", Map.of("name", "  Alice ")), Map.of("trace", "abcd"));
        operator.flatMap(record.withField("enabled", false), output);
        operator.flatMap(record.withoutField("enabled"), output);
        operator.flatMap(record, output);

        assertEquals(1, results.size());
        DataEntity result = results.get(0);
        assertEquals(new DataEntity(record.id(), record.timestamp(), Map.of("orderId", 7,
                "amount", new BigDecimal("3.38"), "kind", "bundle", "label", "ALICE"), record.headers()), result);
        assertEquals(List.of("orderId", "amount", "kind", "label"), List.copyOf(result.fields().keySet()));
    }

    @Test
    void expandsStarWithOverridesFromTheOriginalSnapshotAndExactPathPrecedence() {
        Map<String, Object> original = new LinkedHashMap<>();
        original.put("a", 3);
        original.put("b", false);
        original.put("nested.n", 7);
        original.put("nested", Map.of("n", 8));
        var query = parse("select *, a as b, b as a, nested.n as n, missing from INPUT;").compile();
        Map<String, Object> result = query.project(original);
        assertEquals(List.of("a", "b", "nested.n", "nested", "n", "missing"), List.copyOf(result.keySet()));
        assertEquals(3, result.get("b"));
        assertEquals(false, result.get("a"));
        assertEquals(7, result.get("n"));
        assertNull(result.get("missing"));
        assertEquals(3, original.get("a"));
        assertEquals(false, original.get("b"));
    }

    @Test
    void evaluatesOnlySelectedBranchesAndAppliesOperatorPrecedence() {
        var query = parse("""
                SELECT CASE grade WHEN 'A' THEN 'best' WHEN 'B' THEN 'good' ELSE 1 / 0 END AS rating,
                       COALESCE(missing, assigned, 1 / 0) AS owner, 2 + 3 * -4 AS score,
                       CASE WHEN absent IS NOT NULL THEN absent END AS other
                  FROM input WHERE (flag OR 1 / 0 > 1) AND NOT grade IN ('C','D') AND amount BETWEEN 0 AND 2
                """).compile();
        Map<String, Object> result = query.project(Map.of("grade", "B", "assigned", "Lee", "flag", true, "amount", 2));
        assertEquals("good", result.get("rating"));
        assertEquals("Lee", result.get("owner"));
        assertEquals(new BigDecimal("-10"), result.get("score"));
        assertNull(result.get("other"));
        assertNull(parse("SELECT 1 / 0 AS bad FROM input WHERE false").compile().project(Map.of()));
    }

    @Test
    void implementsThreeValuedPredicatesAndNullPropagation() {
        var query = parse("""
                SELECT NULL OR TRUE AS yes, NULL AND FALSE AS no, NULL AND TRUE AS unknown,
                       NOT (NULL = NULL) AS eq, NULLIF(2, 2.0) AS same, 3 NOT IN (1, NULL) AS excluded,
                       CAST(NULL AS INT) AS emptyNumber, CONCAT('a', NULL) AS emptyText, missing + 1 AS numberValue
                FROM input WHERE missing IS NULL
                """).compile();
        Map<String, Object> values = query.project(Map.of());
        assertEquals(true, values.remove("yes"));
        assertEquals(false, values.remove("no"));
        assertEquals(7, values.size());
        values.values().forEach(org.junit.jupiter.api.Assertions::assertNull);
        assertNull(parse("SELECT * FROM input WHERE x <> NULL").compile().project(Map.of("x", 1)));
    }

    @Test
    void supportsQuotedNamesEscapesCastsAndUnicodeCodePoints() {
        var query = parse("""
                SELECT CONCAT(LOWER(`Full Name`), ';', 'O''Neil') AS "order name",
                       SUBSTRING('a🙂b', 2, 1) AS emoji, LENGTH('🙂!') AS size,
                       CAST('3' AS INT) AS i, CAST('4' AS BIGINT) AS l, CAST('1' AS BOOLEAN) AS b,
                       ABS(CAST('-2.50' AS DECIMAL)) AS amount, CAST(7 AS VARCHAR) || '!' AS text
                  FROM input WHERE 1.0 IN (1, 2)
                """).compile();
        assertEquals(Map.of("order name", "bob;O'Neil", "emoji", "🙂", "size", 2, "i", 3, "l", 4L,
                "b", true, "amount", new BigDecimal("2.50"), "text", "7!"), query.project(Map.of("Full Name", "BOB")));
    }

    @Test
    void reportsEvaluationFailureWithRecordIdentityAndCause() {
        var operator = new SqlTransformFactory.ProjectRows(parse("SELECT 1 / divisor AS result FROM input"));
        operator.open(DefaultOpenContext.INSTANCE);
        var entity = new DataEntity("bad-id", 0, Map.of("divisor", 0), Map.of());
        var error = assertThrows(IllegalArgumentException.class,
                () -> operator.flatMap(entity, new ListCollector<>(new ArrayList<>())));
        assertTrue(error.getMessage().contains("bad-id"));
        assertInstanceOf(ArithmeticException.class, error.getCause());
    }

    @Test
    void rejectsInvalidOrExternalOperationsAtConfigurationTime() {
        assertThrows(IllegalArgumentException.class, () -> SqlTransformConfig.parse(null));
        assertThrows(IllegalArgumentException.class, () -> SqlTransformConfig.parse(JSON.createObjectNode().put("query", 3)));
        for (String query : List.of(" ", "SELECT *", "SELECT * FROM other", "UPDATE input SET x=1",
                "SELECT * FROM input; SELECT * FROM input", "SELECT x INTO t FROM input",
                "SELECT * FROM input JOIN input b ON true", "SELECT * FROM input GROUP BY id",
                "SELECT * FROM input ORDER BY x", "SELECT * FROM input UNION SELECT * FROM input",
                "SELECT (SELECT name FROM input) AS x FROM input", "SELECT * FROM input WHERE x IN (SELECT x FROM input)",
                "SELECT SUM(x) AS n FROM input", "SELECT file_read(path) AS x FROM input",
                "SELECT UPPER(a,b) AS x FROM input", "SELECT CAST(a AS UNKNOWN) AS v FROM input",
                "SELECT x, y AS x FROM input", "SELECT a + b FROM input", "SELECT 1 AS x FROM input WHERE",
                "SELECT 'bad AS x FROM input", "SELECT CASE WHEN x THEN 1 FROM input",
                "SELECT " + "(".repeat(1000) + "x" + ")".repeat(1000) + " FROM input")) {
            var error = assertThrows(IllegalArgumentException.class, () -> parse(query), query);
            assertTrue(error.getMessage().contains("SQL_TRANSFORM"), query);
        }
    }

    private static SqlTransformConfig parse(String query) {
        return SqlTransformConfig.parse(JSON.createObjectNode().put("query", query));
    }
}
