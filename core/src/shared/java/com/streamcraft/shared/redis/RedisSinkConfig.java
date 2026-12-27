package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;

public record RedisSinkConfig(RedisConfig redis, RedisKeyTemplate key, int expireSeconds, int batchSize,
                              int flushIntervalMillis, int maxRetries, int retryBackoffMillis) implements Serializable {

    public static RedisSinkConfig parse(JsonNode config) {
        return new RedisSinkConfig(RedisConfig.parse(config), RedisKeyTemplate.parse(config),
                RedisConfig.integer(config, "expireSeconds", 0, 0, Integer.MAX_VALUE),
                RedisConfig.integer(config, "batchSize", 1, 1, 4096),
                RedisConfig.integer(config, "flushIntervalMillis", 1000, 1, Integer.MAX_VALUE),
                RedisConfig.integer(config, "maxRetries", 0, 0, 10),
                RedisConfig.integer(config, "retryBackoffMillis", 500, 0, 60_000));
    }
}
