package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.redis.RedisConfig;
import com.streamcraft.shared.redis.RedisSinkConfig;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;

public class RedisSinkFactory {

    public void attach(DataStream<DataEntity> input, PipelineNode node) {
        RedisSinkConfig config = RedisSinkConfig.parse(node.config());
        input.addSink(new RedisSinkFunction(config)).name(node.name());
    }

    static final class RedisSinkFunction extends RichSinkFunction<DataEntity> {
        private static final long serialVersionUID = 1L;
        private final RedisSinkConfig config;
        private transient Jedis client;

        RedisSinkFunction(RedisSinkConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) {
            client = RedisClientSupport.connect(config.redis());
        }

        @Override
        public void invoke(DataEntity row, Context context) {
            String key = config.key().resolve(row.fields());
            if (key == null) {
                throw new IllegalArgumentException("REDIS_SINK key requires non-empty scalar field values.");
            }
            Object value = FieldPathSupport.lookup(row.fields(), config.redis().valueField()).value();
            // Every write is acknowledged synchronously before the next record or checkpoint.
            try {
                if (config.redis().dataType() == RedisConfig.DataType.HASH) {
                    client.hset(key, hash(value));
                    if (config.expireSeconds() > 0 && client.expire(key, config.expireSeconds()) != 1) {
                        throw new IllegalStateException("REDIS_SINK failed to set HASH expiry.");
                    }
                } else if (config.expireSeconds() > 0) {
                    client.setex(key, config.expireSeconds(), scalar(value));
                } else {
                    client.set(key, scalar(value));
                }
            } catch (JedisException failure) {
                throw new IllegalStateException("REDIS_SINK write failed.");
            }
        }

        private static Map<String, String> hash(Object value) {
            if (!(value instanceof Map<?, ?> fields) || fields.isEmpty()) {
                throw new IllegalArgumentException("REDIS_SINK HASH valueField must be a non-empty map.");
            }
            Map<String, String> hash = new LinkedHashMap<>();
            for (var entry : fields.entrySet()) {
                if (!(entry.getKey() instanceof String field)) {
                    throw new IllegalArgumentException("REDIS_SINK HASH field names must be strings.");
                }
                hash.put(field, scalar(entry.getValue()));
            }
            return hash;
        }

        private static String scalar(Object value) {
            if (value instanceof CharSequence || value instanceof Number || value instanceof Boolean) {
                return value.toString();
            }
            throw new IllegalArgumentException("REDIS_SINK requires non-null scalar values.");
        }

        @Override
        public void close() {
            if (client != null) {
                client.close();
                client = null;
            }
        }
    }
}
