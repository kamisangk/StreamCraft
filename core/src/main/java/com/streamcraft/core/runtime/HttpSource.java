package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.http.HttpSourceConfig;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.SimpleVersionedSerializer;

final class HttpSource implements Source<DataEntity, HttpSource.Split, HttpSource.Pending> {
    private static final long serialVersionUID = 1L;
    private final HttpSourceConfig config;

    HttpSource(HttpSourceConfig config) {
        this.config = config;
    }

    // Position identifies the next request. A checkpoint also retains the unread tail of the previous response.
    record Position(long poll, int pageIndex, String cursor) {
        Position {
            if (poll < 0 || pageIndex < 0 || cursor == null) {
                throw new IllegalArgumentException("Invalid HTTP source position.");
            }
        }

        @Override
        public String toString() {
            return "Position[poll=" + poll + ", pageIndex=" + pageIndex + "]";
        }
    }

    record Split(Position position, List<Map<String, Object>> unread) implements SourceSplit {
        Split {
            if (position == null || unread == null) {
                throw new IllegalArgumentException("Invalid HTTP source split.");
            }
            unread = List.copyOf(unread);
        }

        @Override
        public String splitId() {
            return "http";
        }

        @Override
        public String toString() {
            return "Split[" + position + ", unread=" + unread.size() + "]";
        }
    }

    record Pending(Split split) { }

    @Override
    public Boundedness getBoundedness() {
        return config.maxPolls() == 0 ? Boundedness.CONTINUOUS_UNBOUNDED : Boundedness.BOUNDED;
    }

    @Override
    public SourceReader<DataEntity, Split> createReader(SourceReaderContext context) {
        return new HttpSourceReader(config);
    }

    @Override
    public SplitEnumerator<Split, Pending> createEnumerator(SplitEnumeratorContext<Split> context) {
        Position initial = new Position(0, 0, config.initialCursor());
        return restoreEnumerator(context, new Pending(new Split(initial, List.of())));
    }

    @Override
    public SplitEnumerator<Split, Pending> restoreEnumerator(SplitEnumeratorContext<Split> context, Pending state) {
        return new SplitEnumerator<>() {
            private Split pending = state.split();

            @Override
            public void start() { }

            @Override
            public void addReader(int subtaskId) {
                if (pending != null) {
                    context.assignSplit(pending, subtaskId);
                    pending = null;
                }
                context.signalNoMoreSplits(subtaskId);
            }

            @Override
            public void handleSplitRequest(int subtaskId, String hostname) { }

            @Override
            public void addSplitsBack(List<Split> splits, int subtaskId) {
                if (!splits.isEmpty()) {
                    pending = splits.get(0);
                }
            }

            @Override
            public Pending snapshotState(long checkpointId) {
                return new Pending(pending);
            }

            @Override
            public void close() { }
        };
    }

    @Override
    public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new StateSerializer<>(Split.class);
    }

    @Override
    public SimpleVersionedSerializer<Pending> getEnumeratorCheckpointSerializer() {
        return new StateSerializer<>(Pending.class);
    }

    private record StateSerializer<T>(Class<T> type) implements SimpleVersionedSerializer<T> {
        private static final ObjectMapper JSON = new ObjectMapper()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);

        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(T value) throws IOException {
            return JSON.writeValueAsBytes(value);
        }

        @Override
        public T deserialize(int version, byte[] bytes) throws IOException {
            if (version != getVersion() || bytes == null) {
                throw new IOException("Unsupported HTTP source checkpoint.");
            }
            try {
                T result = JSON.readValue(bytes, type);
                if (result != null) {
                    return result;
                }
            } catch (IOException invalid) {
                // Checkpoint contents may include a sensitive cursor or response data.
            }
            throw new IOException("Invalid HTTP source checkpoint.");
        }
    }
}
