package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.RedisSinkFactory.RedisSinkFunction;
import com.streamcraft.shared.redis.RedisSinkConfig;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.functions.DefaultOpenContext;
import org.junit.jupiter.api.Test;

class RedisSinkTest {

    @Test
    void validatesTemplatesAndExpiry() {
        var json = new ObjectMapper().createObjectNode().put("host", "localhost").put("password", "secret");
        for (String key : List.of("", "user:${}", "${a..b}", "${x", "${${id}}")) {
            assertThrows(IllegalArgumentException.class, () -> RedisSinkConfig.parse(json.put("key", key)));
        }
        var config = RedisSinkConfig.parse(json.put("key", "${tenant.id}:${code}"));
        assertEquals(0, config.expireSeconds());
        assertEquals(1, config.batchSize());
        assertEquals(0, config.maxRetries());
        for (var invalid : List.of(json.deepCopy().put("batchSize", 4097), json.deepCopy().put("flushIntervalMillis", 0),
                json.deepCopy().put("maxRetries", 11), json.deepCopy().put("retryBackoffMillis", -1))) {
            assertThrows(IllegalArgumentException.class, () -> RedisSinkConfig.parse(invalid));
        }
        assertFalse(config.toString().contains("secret"));
        assertEquals("flat:$1", config.key().resolve(Map.of("tenant.id", "flat", "tenant", Map.of("id", 7), "code", "$1")));
        assertThrows(IllegalArgumentException.class, () -> RedisSinkConfig.parse(json.put("expireSeconds", -1)));
    }

    @Test
    void writesStringImmediatelyAndRejectsMissingFields() throws Exception {
        try (var server = new RedisFixture(command -> "+OK\r\n")) {
            for (int ttl : List.of(0, 45)) {
                var config = RedisSinkConfig.parse(server.config().put("key", "user:${account.id}")
                        .put("valueField", "account.name").put("expireSeconds", ttl));
                var sink = new RedisSinkFunction(config);
                try {
                    sink.open(DefaultOpenContext.INSTANCE);
                    sink.invoke(row(Map.of("account", Map.of("id", 7, "name", "Zoë"))), null);
                    assertEquals(ttl == 0 ? List.of("SET", "user:7", "Zoë") : List.of("SETEX", "user:7", "45", "Zoë"),
                            server.commands().get(ttl == 0 ? 0 : 1));
                    assertThrows(IllegalArgumentException.class, () -> sink.invoke(row(Map.of()), null));
                    assertThrows(IllegalArgumentException.class, () -> sink.invoke(row(Map.of("account.id", 7)), null));
                } finally {
                    sink.close();
                }
            }
            assertEquals(2, server.commands().size());
        }
    }

    @Test
    void writesHashAndPropagatesExpiryFailureWithoutData() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(0)) {
            case "HSET" -> ":1\r\n";
            case "EXPIRE" -> command.get(1).equals("user:7") ? ":1\r\n" : "-ERR private data\r\n";
            default -> throw new AssertionError(command);
        })) {
            var sink = new RedisSinkFunction(RedisSinkConfig.parse(server.config().put("key", "user:${id}")
                    .put("dataType", "HASH").put("expireSeconds", 120)));
            try {
                sink.open(DefaultOpenContext.INSTANCE);
                assertThrows(IllegalArgumentException.class, () -> sink.invoke(row(Map.of("id", 7, "value", "bad")), null));
                sink.invoke(row(Map.of("id", 7, "value", Map.of("active", true))), null);
                assertEquals(List.of(List.of("HSET", "user:7", "active", "true"),
                        List.of("EXPIRE", "user:7", "120")), server.commands());
                var error = assertThrows(IllegalStateException.class,
                        () -> sink.invoke(row(Map.of("id", 8, "value", Map.of("active", false))), null));
                assertFalse(error.getMessage().contains("private"));
                assertNull(error.getCause());
            } finally {
                sink.close();
            }
        }
    }

    @Test
    void pipelinesInOrderAndFlushesAtSnapshotAndEndOfInput() throws Exception {
        try (var server = new RedisFixture(command -> switch (command.get(2)) {
            case "first" -> "";
            case "second" -> "+OK\r\n+OK\r\n";
            default -> "+OK\r\n";
        })) {
            var sink = new RedisSinkFunction(RedisSinkConfig.parse(server.config().put("key", "k").put("batchSize", 2)));
            try {
                sink.open(DefaultOpenContext.INSTANCE);
                sink.invoke(row(Map.of("value", "first")), null);
                assertTrue(server.commands().isEmpty());
                sink.invoke(row(Map.of("value", "second")), null);
                assertEquals(2, server.commands().size());
                sink.invoke(row(Map.of("value", "third")), null);
                sink.snapshotState(null);
                assertEquals(3, server.commands().size());
                sink.invoke(row(Map.of("value", "fourth")), null);
                sink.finish();
                assertEquals(4, server.commands().size());
            } finally {
                sink.close();
            }
            assertEquals(List.of("first", "second", "third", "fourth"), server.commands().stream().map(c -> c.get(2)).toList());
        }
    }

    @Test
    void retriesTransientFailureInOriginalOrderWithBoundedAttempts() throws Exception {
        var attempts = new AtomicInteger();
        try (var server = new RedisFixture(command -> command.get(2).equals("first") && attempts.incrementAndGet() != 2
                ? "-BUSY private diagnostic\r\n" : "+OK\r\n")) {
            var sink = new RedisSinkFunction(RedisSinkConfig.parse(server.config().put("key", "k").put("batchSize", 2)
                    .put("maxRetries", 1).put("retryBackoffMillis", 0)));
            try {
                sink.open(DefaultOpenContext.INSTANCE);
                sink.invoke(row(Map.of("value", "first")), null);
                sink.invoke(row(Map.of("value", "second")), null);
                assertEquals(List.of("first", "second", "first", "second"), server.commands().stream().map(c -> c.get(2)).toList());
                sink.invoke(row(Map.of("value", "first")), null);
                var failure = assertThrows(IllegalStateException.class, () -> sink.snapshotState(null));
                assertFalse(failure.getMessage().contains("private"));
                assertNull(failure.getCause());
            } finally {
                sink.close();
            }
            assertEquals(6, server.commands().size());
        }
    }

    @Test
    void wrongTypeNeverRetriesOrExpiresExistingKey() throws Exception {
        try (var server = new RedisFixture(command -> command.get(1).equals("bad")
                ? "-WRONGTYPE private diagnostic\r\n" : ":1\r\n")) {
            var sink = new RedisSinkFunction(RedisSinkConfig.parse(server.config().put("key", "${id}").put("dataType", "HASH")
                    .put("batchSize", 2).put("expireSeconds", 20).put("maxRetries", 2).put("retryBackoffMillis", 0)));
            try {
                sink.open(DefaultOpenContext.INSTANCE);
                sink.invoke(row(Map.of("id", "bad", "value", Map.of("field", 1))), null);
                assertThrows(IllegalStateException.class,
                        () -> sink.invoke(row(Map.of("id", "good", "value", Map.of("field", 2))), null));
            } finally {
                sink.close();
            }
            assertEquals(List.of(List.of("HSET", "bad", "field", "1"), List.of("HSET", "good", "field", "2"),
                    List.of("EXPIRE", "good", "20")), server.commands());
        }
    }

    private static DataEntity row(Map<String, Object> fields) {
        return new DataEntity("row", 1L, fields, Map.of());
    }
}
