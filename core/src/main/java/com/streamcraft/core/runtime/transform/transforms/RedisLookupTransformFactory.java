package com.streamcraft.core.runtime.transform.transforms;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.RedisClientSupport;
import com.streamcraft.core.runtime.transform.TransformFactory;
import com.streamcraft.core.runtime.transform.TransformOutputs;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.redis.RedisLookupConfig;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

public final class RedisLookupTransformFactory implements TransformFactory {
    private final boolean preview;

    public RedisLookupTransformFactory() {
        this(false);
    }

    public RedisLookupTransformFactory(boolean preview) {
        this.preview = preview;
    }

    @Override
    public TransformOutputs apply(DataStream<DataEntity> input, PipelineNode node) {
        RedisLookupConfig config = RedisLookupConfig.parse(node.config());
        if (preview) {
            return TransformOutputs.single(input);
        }
        return TransformOutputs.single(input.flatMap(new LookupFunction(config)).name(node.name()));
    }

    static final class LookupFunction extends RichFlatMapFunction<DataEntity, DataEntity> {
        private static final long serialVersionUID = 1L;
        private final RedisLookupConfig config;
        private transient Jedis client;
        private transient Map<String, CacheEntry> cache;

        LookupFunction(RedisLookupConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) {
            if (config.cacheEnabled()) {
                cache = new LinkedHashMap<>(16, 0.75f, true);
            }
        }

        @Override
        public void flatMap(DataEntity row, Collector<DataEntity> out) {
            String key = config.key().resolve(row.fields());
            Object value = key == null ? null : lookup(key);
            if (value == null) {
                if (config.joinType() == RedisLookupConfig.JoinType.LEFT) {
                    out.collect(row);
                }
                return;
            }
            // Keep cached hashes isolated from downstream mutations.
            if (value instanceof Map<?, ?> hash) {
                value = new LinkedHashMap<>(hash);
            }
            var fields = FieldPathSupport.withField(row.fields(), config.redis().valueField(), value);
            out.collect(new DataEntity(row.id(), row.timestamp(), fields, row.headers()));
        }

        private Object lookup(String key) {
            CacheEntry entry = cache == null ? null : cache.get(key);
            if (entry != null) {
                int ttl = entry.value() == null ? config.cacheMissTtlMs() : config.cacheTtlMs();
                if (System.nanoTime() - entry.createdNanos() < TimeUnit.MILLISECONDS.toNanos(ttl)) {
                    return entry.value();
                }
                cache.remove(key);
            }
            if (client == null) {
                client = RedisClientSupport.connect(config.redis());
            }
            Object value = RedisClientSupport.read(client, config.redis().dataType(), key);
            if (cache != null && (value != null || config.cacheMissTtlMs() > 0)) {
                cache.put(key, new CacheEntry(value, System.nanoTime()));
                if (cache.size() > config.cacheMaxSize()) {
                    cache.remove(cache.keySet().iterator().next());
                }
            }
            return value;
        }

        @Override
        public void close() {
            cache = null;
            if (client != null) {
                client.close();
                client = null;
            }
        }

        private record CacheEntry(Object value, long createdNanos) {
        }
    }
}
