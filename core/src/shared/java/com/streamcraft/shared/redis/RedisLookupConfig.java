package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Locale;

public record RedisLookupConfig(RedisConfig redis, RedisKeyTemplate key, JoinType joinType,
                                boolean cacheEnabled, int cacheMaxSize, int cacheTtlMs) implements Serializable {

    public enum JoinType { LEFT, INNER }

    public static RedisLookupConfig parse(JsonNode config) {
        RedisConfig redis = RedisConfig.parse(config);
        RedisKeyTemplate key = RedisKeyTemplate.parse(config);
        JoinType joinType;
        try {
            joinType = JoinType.valueOf(RedisConfig.text(config, "joinType", "LEFT").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("REDIS_LOOKUP joinType must be LEFT or INNER.");
        }
        if (config.hasNonNull("cacheEnabled") && !config.path("cacheEnabled").isBoolean()) {
            throw new IllegalArgumentException("REDIS_LOOKUP cacheEnabled must be a boolean.");
        }
        return new RedisLookupConfig(redis, key, joinType, config.path("cacheEnabled").asBoolean(true),
                RedisConfig.integer(config, "cacheMaxSize", 1000, 1, Integer.MAX_VALUE),
                RedisConfig.integer(config, "cacheTtlMs", 60_000, 1, Integer.MAX_VALUE));
    }
}
