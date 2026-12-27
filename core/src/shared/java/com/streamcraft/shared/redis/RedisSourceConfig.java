package com.streamcraft.shared.redis;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.Locale;

public record RedisSourceConfig(RedisConfig redis, String keyPattern, int scanCount, int pipelineSize,
                                ReadMode readMode, int pollIntervalMillis, int maxPolls) implements Serializable {

    public enum ReadMode { FULL, POLLING }

    public static RedisSourceConfig parse(JsonNode config) {
        RedisConfig redis = RedisConfig.parse(config);
        if (redis.valueField().equals("key") || redis.valueField().startsWith("key.")) {
            throw new IllegalArgumentException("REDIS_SOURCE valueField conflicts with the key field.");
        }
        String pattern = RedisConfig.text(config, "keyPattern", "*");
        if (pattern.isBlank()) {
            throw new IllegalArgumentException("REDIS_SOURCE keyPattern must be non-empty.");
        }
        ReadMode mode;
        try {
            mode = ReadMode.valueOf(RedisConfig.text(config, "readMode", "FULL").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("REDIS_SOURCE readMode must be FULL or POLLING.");
        }
        int scanCount = RedisConfig.integer(config, "scanCount", 100, 1, Integer.MAX_VALUE);
        return new RedisSourceConfig(redis, pattern, scanCount,
                RedisConfig.integer(config, "pipelineSize", Math.min(scanCount, 256), 1, 4096), mode,
                RedisConfig.integer(config, "pollIntervalMillis", 5000, 1, Integer.MAX_VALUE),
                RedisConfig.integer(config, "maxPolls", 0, 0, Integer.MAX_VALUE));
    }

    @Override
    public String toString() {
        return "RedisSourceConfig[redacted]";
    }
}
