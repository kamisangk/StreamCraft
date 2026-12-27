package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.redis.RedisConfig;
import com.streamcraft.shared.redis.RedisSourceConfig;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.core.io.InputStatus;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Response;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.ScanParams;

final class RedisSourceReader implements SourceReader<DataEntity, RedisSource.Split> {

    private static final int MAX_PIPELINE_SIZE = 256;
    private final RedisSourceConfig config;
    private final ScanParams params;
    private final ArrayDeque<String> unreadKeys = new ArrayDeque<>();
    private final ArrayDeque<Response<?>> responses = new ArrayDeque<>();
    private final CompletableFuture<Void> available = new CompletableFuture<>();
    private String nextCursor;
    private Jedis client;

    RedisSourceReader(RedisSourceConfig config) {
        this.config = config;
        params = new ScanParams().match(config.keyPattern()).count(config.scanCount());
    }

    @Override
    public void start() {
    }

    @Override
    public InputStatus pollNext(ReaderOutput<DataEntity> output) {
        if (!available.isDone()) {
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (unreadKeys.isEmpty() && nextCursor == null) {
            return InputStatus.END_OF_INPUT;
        }
        if (client == null) {
            client = RedisClientSupport.connect(config.redis());
        }
        if (unreadKeys.isEmpty()) {
            scanPage();
        }
        if (!unreadKeys.isEmpty()) {
            String key = unreadKeys.getFirst();
            Object value = nextValue();
            // A key can expire between SCAN and GET/HGETALL.
            if (value != null) {
                Map<String, Object> fields = FieldPathSupport.withField(Map.of("key", key), config.redis().valueField(), value);
                output.collect(new DataEntity(key, System.currentTimeMillis(), fields, Map.of()));
            }
            // Prefetched keys stay in the split until successfully emitted or confirmed expired.
            unreadKeys.removeFirst();
            responses.removeFirst();
        }
        return InputStatus.MORE_AVAILABLE;
    }

    private Object nextValue() {
        try {
            if (responses.isEmpty()) {
                int limit = Math.min(config.scanCount(), MAX_PIPELINE_SIZE);
                try (var pipeline = client.pipelined()) {
                    for (String key : unreadKeys) {
                        responses.add(config.redis().dataType() == RedisConfig.DataType.STRING
                                ? pipeline.get(key) : pipeline.hgetAll(key));
                        if (responses.size() == limit) {
                            break;
                        }
                    }
                    pipeline.sync();
                }
            }
            Object value = responses.getFirst().get();
            if (value instanceof Map<?, ?> hash) {
                return hash.isEmpty() ? null : new LinkedHashMap<>(hash);
            }
            return value;
        } catch (JedisException failure) {
            responses.clear();
            throw new IllegalStateException("Redis read failed.");
        }
    }

    private void scanPage() {
        try {
            var page = client.scan(nextCursor, params);
            unreadKeys.addAll(page.getResult());
            nextCursor = page.isCompleteIteration() ? null : page.getCursor();
        } catch (JedisException failure) {
            throw new IllegalStateException("REDIS_SOURCE scan failed.");
        }
    }

    @Override
    public List<RedisSource.Split> snapshotState(long checkpointId) {
        if (nextCursor == null && unreadKeys.isEmpty()) {
            return List.of();
        }
        return List.of(new RedisSource.Split(nextCursor, List.copyOf(unreadKeys)));
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return available;
    }

    @Override
    public void addSplits(List<RedisSource.Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        if (splits.size() != 1 || nextCursor != null || !unreadKeys.isEmpty()) {
            throw new IllegalStateException("REDIS_SOURCE requires a single SCAN split.");
        }
        RedisSource.Split split = splits.get(0);
        nextCursor = split.nextCursor();
        unreadKeys.addAll(split.unreadKeys());
        available.complete(null);
    }

    @Override
    public void notifyNoMoreSplits() {
        available.complete(null);
    }

    @Override
    public void close() {
        responses.clear();
        if (client != null) {
            client.close();
            client = null;
        }
    }
}
