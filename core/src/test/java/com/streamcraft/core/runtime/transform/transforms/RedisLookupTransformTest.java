package com.streamcraft.core.runtime.transform.transforms;

import static com.streamcraft.core.runtime.RedisFixture.array;
import static com.streamcraft.core.runtime.RedisFixture.bulk;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.model.PipelineNodeType;
import com.streamcraft.core.model.PipelineOperator;
import com.streamcraft.core.runtime.ExecutionMode;
import com.streamcraft.core.runtime.RedisFixture;
import com.streamcraft.core.runtime.transform.TransformOperatorFactory;
import com.streamcraft.core.runtime.transform.transforms.RedisLookupTransformFactory.LookupFunction;
import com.streamcraft.shared.port.RuntimePortContract;
import com.streamcraft.shared.redis.RedisLookupConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class RedisLookupTransformTest {

    @Test
    void validatesJoinAndCacheAndPreservesInnerPreview() throws Exception {
        var json = new ObjectMapper().createObjectNode().put("host", "localhost").put("key", "user:${id}");
        var defaults = RedisLookupConfig.parse(json);
        assertEquals(RedisLookupConfig.JoinType.LEFT, defaults.joinType());
        assertTrue(defaults.cacheEnabled());
        assertEquals(1000, defaults.cacheMaxSize());
        assertEquals(60_000, defaults.cacheTtlMs());
        assertEquals(123, RedisLookupConfig.parse(json.deepCopy().put("cacheTtlMs", 123)).cacheMissTtlMs());
        assertThrows(IllegalArgumentException.class, () -> RedisLookupConfig.parse(json.deepCopy().put("cacheMissTtlMs", -1)));
        for (var invalid : List.of(json.deepCopy().put("joinType", "RIGHT"), json.deepCopy().put("cacheEnabled", 1),
                json.deepCopy().put("cacheMaxSize", 0), json.deepCopy().put("cacheTtlMs", -1))) {
            assertThrows(IllegalArgumentException.class, () -> RedisLookupConfig.parse(invalid));
        }
        try (var env = StreamExecutionEnvironment.getExecutionEnvironment()) {
            var node = new PipelineNode("lookup", "lookup", PipelineNodeType.TRANSFORM,
                    PipelineOperator.REDIS_LOOKUP, json.put("joinType", "INNER"));
            var input = env.fromData(row(7));
            var result = new TransformOperatorFactory().apply(
                    Map.of(RuntimePortContract.RECORDS_PORT, input), node, ExecutionMode.PREVIEW);
            assertSame(input, result.streamsByPort().get(RuntimePortContract.RECORDS_PORT));
        }
    }

    @Test
    void leftCachesHitsAndMissesAndEvictsLeastRecentlyUsedKeys() throws Exception {
        try (var server = new RedisFixture(command -> bulk(command.get(1).equals("u:2") ? null : "hit"))) {
            var function = new LookupFunction(RedisLookupConfig.parse(server.config().put("key", "u:${id}")
                    .put("cacheMaxSize", 2).put("valueField", "profile.name")));
            try {
                function.open(DefaultOpenContext.INSTANCE);
                List<DataEntity> rows = new ArrayList<>();
                var output = new ListCollector<>(rows);
                var missing = row(2);
                for (var row : List.of(row(1), missing, missing, row(1), row(3), missing)) {
                    function.flatMap(row, output);
                }
                assertEquals(6, rows.size());
                assertEquals(Map.of("name", "hit"), rows.get(0).fields().get("profile"));
                assertEquals(Map.of("trace", "abc"), rows.get(0).headers());
                assertSame(missing, rows.get(1));
                assertEquals(List.of(List.of("GET", "u:1"), List.of("GET", "u:2"), List.of("GET", "u:3"),
                        List.of("GET", "u:2")), server.commands());
            } finally {
                function.close();
            }
        }
    }

    @Test
    void innerDropsMissingKeysAndProtectsCachedHashes() throws Exception {
        try (var server = new RedisFixture(command -> command.get(1).equals("u:1") ? array("name", "Ada") : array())) {
            var function = new LookupFunction(RedisLookupConfig.parse(server.config().put("key", "u:${id}")
                    .put("dataType", "HASH").put("joinType", "INNER")));
            try {
                function.open(DefaultOpenContext.INSTANCE);
                List<DataEntity> rows = new ArrayList<>();
                var output = new ListCollector<>(rows);
                function.flatMap(new DataEntity("x", 0L, Map.of(), Map.of()), output);
                function.flatMap(row(2), output);
                assertTrue(rows.isEmpty());
                function.flatMap(row(1), output);
                ((Map<?, ?>) rows.get(0).fields().get("value")).clear();
                function.flatMap(row(1), output);
                assertEquals(Map.of("name", "Ada"), rows.get(1).fields().get("value"));
                assertEquals(List.of(List.of("HGETALL", "u:2"), List.of("HGETALL", "u:1")), server.commands());
            } finally {
                function.close();
            }
        }
    }

    @Test
    void disabledMissCachingLeavesPositiveEntriesInTheLru() throws Exception {
        try (var server = new RedisFixture(command -> bulk(command.get(1).equals("u:1") ? "hit" : null))) {
            var function = new LookupFunction(RedisLookupConfig.parse(server.config().put("key", "u:${id}")
                    .put("cacheMaxSize", 1).put("cacheMissTtlMs", 0)));
            try {
                function.open(DefaultOpenContext.INSTANCE);
                var output = new ListCollector<DataEntity>(new ArrayList<>());
                for (int id : List.of(1, 2, 2, 1)) {
                    function.flatMap(row(id), output);
                }
                assertEquals(List.of(List.of("GET", "u:1"), List.of("GET", "u:2"), List.of("GET", "u:2")), server.commands());
            } finally {
                function.close();
            }
        }
    }

    @Test
    void expiredAndDisabledCachesBothRequery() throws Exception {
        try (var server = new RedisFixture(command -> bulk("ok"))) {
            for (boolean enabled : List.of(true, false)) {
                var function = new LookupFunction(RedisLookupConfig.parse(server.config().put("key", "u:${id}")
                        .put("cacheTtlMs", enabled ? 1 : 60_000).put("cacheEnabled", enabled)));
                try {
                    function.open(DefaultOpenContext.INSTANCE);
                    var output = new ListCollector<DataEntity>(new ArrayList<>());
                    function.flatMap(row(1), output);
                    if (enabled) {
                        Thread.sleep(10);
                    }
                    function.flatMap(row(1), output);
                } finally {
                    function.close();
                }
            }
            assertEquals(4, server.commands().size());
        }
    }

    private static DataEntity row(int id) {
        return new DataEntity("row", 1L, Map.of("id", id), Map.of("trace", "abc"));
    }
}
