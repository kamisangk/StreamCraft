package com.streamcraft.core.runtime;

import com.streamcraft.shared.redis.RedisConfig;
import java.util.LinkedHashMap;
import java.util.Map;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;

public final class RedisClientSupport {

    private RedisClientSupport() {
    }

    public static Jedis connect(RedisConfig config) {
        try {
            return openClient(config);
        } catch (JedisException failure) {
            // Server diagnostics can contain credentials or key data.
            throw new IllegalStateException("Redis connection failed.");
        }
    }

    // The sink needs the Jedis exception type to distinguish transient failures before redacting errors.
    static Jedis openClient(RedisConfig config) {
        var client = DefaultJedisClientConfig.builder().timeoutMillis(config.timeoutMs()).database(config.database());
        if (!config.username().isEmpty()) {
            client.user(config.username());
        }
        if (!config.password().isEmpty()) {
            client.password(config.password());
        }
        return new Jedis(config.host(), config.port(), client.build());
    }

    public static Object read(Jedis client, RedisConfig.DataType type, String key) {
        try {
            if (type == RedisConfig.DataType.STRING) {
                return client.get(key);
            }
            Map<String, String> hash = client.hgetAll(key);
            return hash.isEmpty() ? null : new LinkedHashMap<>(hash);
        } catch (JedisException failure) {
            throw new IllegalStateException("Redis read failed.");
        }
    }
}
