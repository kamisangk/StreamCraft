package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.redis.RedisSourceConfig;
import java.io.IOException;
import java.util.List;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

final class RedisSource implements Source<DataEntity, RedisSource.Split, RedisSource.Split> {

    private static final long serialVersionUID = 1L;
    private final RedisSourceConfig config;

    RedisSource(RedisSourceConfig config) {
        this.config = config;
    }

    // A null next cursor marks the last page. Its unread keys are still part of the checkpoint.
    record Split(String nextCursor, List<String> unreadKeys, long completedPolls, long nextPollAtMillis)
            implements SourceSplit {
        static final Split INITIAL = new Split("0", List.of());
        static final Split DONE = new Split(null, List.of());

        Split(String nextCursor, List<String> unreadKeys) {
            this(nextCursor, unreadKeys, 0, 0);
        }

        Split {
            unreadKeys = List.copyOf(unreadKeys);
        }

        @Override
        public String splitId() {
            return "redis-scan";
        }
    }

    @Override
    public Boundedness getBoundedness() {
        return config.readMode() == RedisSourceConfig.ReadMode.POLLING && config.maxPolls() == 0
                ? Boundedness.CONTINUOUS_UNBOUNDED : Boundedness.BOUNDED;
    }

    @Override
    public RedisSourceReader createReader(SourceReaderContext context) {
        return new RedisSourceReader(config);
    }

    @Override
    public SplitEnumerator<Split, Split> createEnumerator(SplitEnumeratorContext<Split> context) {
        return new Enumerator(context, Split.INITIAL);
    }

    @Override
    public SplitEnumerator<Split, Split> restoreEnumerator(SplitEnumeratorContext<Split> context, Split state) {
        return new Enumerator(context, state);
    }

    @Override
    public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new SplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<Split> getEnumeratorCheckpointSerializer() {
        return new SplitSerializer();
    }

    private static final class Enumerator implements SplitEnumerator<Split, Split> {
        private final SplitEnumeratorContext<Split> context;
        private Split pending;

        private Enumerator(SplitEnumeratorContext<Split> context, Split pending) {
            this.context = context;
            this.pending = pending;
        }

        @Override
        public void addReader(int subtaskId) {
            if (subtaskId == 0 && !Split.DONE.equals(pending)) {
                context.assignSplit(pending, subtaskId);
                pending = Split.DONE;
            }
            context.signalNoMoreSplits(subtaskId);
        }

        @Override
        public void addSplitsBack(List<Split> splits, int subtaskId) {
            if (!splits.isEmpty()) {
                pending = splits.get(0);
            }
        }

        @Override
        public Split snapshotState(long checkpointId) {
            return pending;
        }

        @Override
        public void start() {
        }

        @Override
        public void handleSplitRequest(int subtaskId, String hostname) {
            // The sole split is assigned when the reader registers.
        }

        @Override
        public void close() {
        }
    }

    private static final class SplitSerializer implements SimpleVersionedSerializer<Split> {
        private static final ObjectMapper MAPPER = new ObjectMapper();

        @Override
        public int getVersion() {
            return 2;
        }

        @Override
        public byte[] serialize(Split split) throws IOException {
            return MAPPER.writeValueAsBytes(split);
        }

        @Override
        public Split deserialize(int version, byte[] bytes) throws IOException {
            // Version 1 only stored the cursor and unread keys. Missing counters deserialize as zero.
            if (version != 1 && version != getVersion()) {
                throw new IOException("Unsupported Redis split version.");
            }
            return MAPPER.readValue(bytes, Split.class);
        }
    }
}
