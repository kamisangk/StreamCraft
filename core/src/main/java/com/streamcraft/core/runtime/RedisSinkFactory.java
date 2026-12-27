package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.redis.RedisConfig;
import com.streamcraft.shared.redis.RedisSinkConfig;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.Response;
import redis.clients.jedis.exceptions.JedisBusyException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisException;

public class RedisSinkFactory {

    public void attach(DataStream<DataEntity> input, PipelineNode node) {
        RedisSinkConfig config = RedisSinkConfig.parse(node.config());
        input.addSink(new RedisSinkFunction(config)).name(node.name());
    }

    /** At-least-once writes. Retry the same ordered SET/HSET batch before accepting more rows. */
    static final class RedisSinkFunction extends RichSinkFunction<DataEntity> implements CheckpointedFunction {
        private static final long serialVersionUID = 1L;
        private final RedisSinkConfig config;
        private transient Jedis client;
        private transient List<Write> batch;
        private transient boolean pending;
        private transient ScheduledFuture<?> timer;

        private record Write(String key, String value, Map<String, String> hash) {}

        RedisSinkFunction(RedisSinkConfig config) {
            this.config = config;
        }

        @Override
        public void open(OpenContext context) throws InterruptedException {
            batch = new ArrayList<>();
            pending = false;
            executeWithRetry();
            if (config.batchSize() > 1 && context != null) {
                scheduleFlush();
            }
        }

        private void scheduleFlush() {
            RuntimeContext runtime;
            try {
                runtime = getRuntimeContext();
            } catch (IllegalStateException noRuntimeContext) {
                return;
            }
            if (runtime instanceof StreamingRuntimeContext streaming) {
                int interval = config.flushIntervalMillis();
                timer = streaming.getProcessingTimeService().scheduleWithFixedDelay(time -> flush(), interval, interval);
            }
        }

        @Override
        public void invoke(DataEntity row, Context context) throws InterruptedException {
            if (pending) {
                flush();
            }
            String key = config.key().resolve(row.fields());
            if (key == null) {
                throw new IllegalArgumentException("REDIS_SINK key requires non-empty scalar field values.");
            }
            Object value = FieldPathSupport.lookup(row.fields(), config.redis().valueField()).value();
            batch.add(config.redis().dataType() == RedisConfig.DataType.HASH
                    ? new Write(key, null, hash(value)) : new Write(key, scalar(value), null));
            if (batch.size() >= config.batchSize()) {
                flush();
            }
        }

        private void flush() throws InterruptedException {
            if (batch.isEmpty()) {
                return;
            }
            pending = true;
            executeWithRetry();
            batch.clear();
            pending = false;
        }

        private void executeWithRetry() throws InterruptedException {
            for (int attempt = 0; ; attempt++) {
                try {
                    if (client == null) {
                        client = RedisClientSupport.openClient(config.redis());
                    }
                    if (pending) {
                        sendBatch();
                    }
                    return;
                } catch (JedisException failure) {
                    disconnect();
                    boolean retryable = failure instanceof JedisConnectionException || failure instanceof JedisBusyException;
                    if (!retryable || attempt >= config.maxRetries()) {
                        throw new IllegalStateException(pending ? "REDIS_SINK write failed." : "Redis connection failed.");
                    }
                    Thread.sleep(config.retryBackoffMillis());
                }
            }
        }

        private void sendBatch() {
            try (var pipeline = client.pipelined()) {
                if (config.redis().dataType() == RedisConfig.DataType.STRING) {
                    writeStrings(pipeline);
                } else {
                    writeHashes(pipeline);
                }
            }
        }

        private void writeStrings(Pipeline pipeline) {
            int ttl = config.expireSeconds();
            List<Response<String>> writes = new ArrayList<>(batch.size());
            for (Write row : batch) {
                writes.add(ttl > 0 ? pipeline.setex(row.key(), ttl, row.value())
                        : pipeline.set(row.key(), row.value()));
            }
            pipeline.sync();
            for (var reply : writes) {
                if (!"OK".equals(reply.get())) {
                    throw new IllegalStateException("REDIS_SINK write failed.");
                }
            }
        }

        private void writeHashes(Pipeline pipeline) {
            List<Response<Long>> writes = new ArrayList<>(batch.size());
            for (Write row : batch) {
                writes.add(pipeline.hset(row.key(), row.hash()));
            }
            pipeline.sync();
            // A pipeline can partially succeed. Expire successful hashes only, even if a sibling failed.
            List<Response<Long>> expirations = new ArrayList<>();
            JedisException failedWrite = null;
            for (int index = 0; index < writes.size(); index++) {
                try {
                    writes.get(index).get();
                } catch (JedisException failure) {
                    if (failedWrite == null || failedWrite instanceof JedisBusyException) {
                        failedWrite = failure;
                    }
                    continue;
                }
                if (config.expireSeconds() > 0) {
                    expirations.add(pipeline.expire(batch.get(index).key(), config.expireSeconds()));
                }
            }
            pipeline.sync();
            for (var reply : expirations) {
                if (!Long.valueOf(1L).equals(reply.get())) {
                    throw new IllegalStateException("REDIS_SINK failed to set HASH expiry.");
                }
            }
            if (failedWrite != null) {
                throw failedWrite;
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
        public void initializeState(FunctionInitializationContext context) {
            // Upstream replay restores records after the last completed snapshot.
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws InterruptedException {
            flush();
        }

        @Override
        public void finish() throws InterruptedException {
            flush();
        }

        @Override
        public void close() throws InterruptedException {
            if (timer != null) {
                timer.cancel(false);
            }
            try {
                if (batch != null && !pending) {
                    flush();
                }
            } finally {
                disconnect();
            }
        }

        private void disconnect() {
            if (client != null) {
                client.close();
                client = null;
            }
        }
    }
}
