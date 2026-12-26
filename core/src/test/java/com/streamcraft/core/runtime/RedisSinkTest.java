package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.RedisSinkFactory.RedisSinkFunction;
import com.streamcraft.shared.redis.RedisSinkConfig;
import java.util.List;
import java.util.Map;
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

    private static DataEntity row(Map<String, Object> fields) {
        return new DataEntity("row", 1L, fields, Map.of());
    }
}
