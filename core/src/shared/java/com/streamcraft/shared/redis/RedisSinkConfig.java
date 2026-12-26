package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;

public record RedisSinkConfig(RedisConfig redis, RedisKeyTemplate key, int expireSeconds) implements Serializable {

    public static RedisSinkConfig parse(JsonNode config) {
        return new RedisSinkConfig(RedisConfig.parse(config), RedisKeyTemplate.parse(config),
                RedisConfig.integer(config, "expireSeconds", 0, 0, Integer.MAX_VALUE));
    }
}
