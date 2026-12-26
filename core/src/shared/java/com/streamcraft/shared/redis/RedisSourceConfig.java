package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;

public record RedisSourceConfig(RedisConfig redis, String keyPattern, int scanCount) implements Serializable {

    public static RedisSourceConfig parse(JsonNode config) {
        RedisConfig redis = RedisConfig.parse(config);
        if (redis.valueField().equals("key") || redis.valueField().startsWith("key.")) {
            throw new IllegalArgumentException("REDIS_SOURCE valueField conflicts with the key field.");
        }
        String pattern = RedisConfig.text(config, "keyPattern", "*");
        if (pattern.isBlank()) {
            throw new IllegalArgumentException("REDIS_SOURCE keyPattern must be non-empty.");
        }
        return new RedisSourceConfig(redis, pattern, RedisConfig.integer(config, "scanCount", 100, 1, Integer.MAX_VALUE));
    }

    @Override
    public String toString() {
        return "RedisSourceConfig[redacted]";
    }
}
