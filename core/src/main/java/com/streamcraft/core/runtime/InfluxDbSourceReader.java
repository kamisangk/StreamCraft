package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.InfluxDbResultDecoder.Row;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig;
import com.streamcraft.shared.influxdb.InfluxDbSourceConfig.ReadMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;

final class InfluxDbSourceReader implements SourceReader<DataEntity, InfluxDbSourceSplit> {
    private final SourceReaderContext context;
    private final InfluxDbSourceConfig config;
    private final InfluxDbQueryClient client;
    private final InfluxDbResultDecoder decoder;
    private final ArrayDeque<InfluxDbSourceSplit> pendingSplits = new ArrayDeque<>();
    private final ArrayDeque<Row> records = new ArrayDeque<>();
    private CompletableFuture<Void> available = new CompletableFuture<>();
    private InfluxDbSourceSplit split;
    private boolean started;
    private boolean noMoreSplits;
    private int polls;

    InfluxDbSourceReader(SourceReaderContext context, InfluxDbSourceConfig config) {
        this.context = context;
        this.config = config;
        client = new InfluxDbQueryClient(config);
        decoder = new InfluxDbResultDecoder(config);
    }

    @Override
    public void start() {
        started = true;
        context.sendSplitRequest();
    }

    @Override
    public InputStatus pollNext(ReaderOutput<DataEntity> output) throws Exception {
        if (!started || !available.isDone()) {
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (!records.isEmpty()) {
            return emit(output);
        }
        if (split == null || splitFinished()) {
            split = pendingSplits.pollFirst();
            polls = 0;
        }
        if (split == null) {
            if (noMoreSplits) {
                return InputStatus.END_OF_INPUT;
            }
            available = new CompletableFuture<>();
            return InputStatus.NOTHING_AVAILABLE;
        }

        records.addAll(decoder.decode(client.query(split)));
        polls++;
        if (!records.isEmpty()) {
            return emit(output);
        }
        if (splitFinished()) {
            return InputStatus.MORE_AVAILABLE;
        }
        available = new CompletableFuture<>();
        available.completeOnTimeout(null, config.pollIntervalMillis(), TimeUnit.MILLISECONDS);
        return InputStatus.NOTHING_AVAILABLE;
    }

    private boolean splitFinished() {
        return config.readMode() == ReadMode.FULL || (config.maxPolls() > 0 && polls >= config.maxPolls());
    }

    private InputStatus emit(ReaderOutput<DataEntity> output) {
        Row row = records.getFirst();
        output.collect(row.entity());
        records.removeFirst();
        if (config.readMode() == ReadMode.INCREMENTAL && row.cursor() != null) {
            var state = new IncrementalSourceState(config.cursorType().name(), config.cursorField(), row.cursor(),
                    config.idField(), row.id());
            split = new InfluxDbSourceSplit(split.splitId(), state, split.pageIndex());
        }
        return records.isEmpty() ? InputStatus.NOTHING_AVAILABLE : InputStatus.MORE_AVAILABLE;
    }

    @Override
    public List<InfluxDbSourceSplit> snapshotState(long checkpointId) {
        var snapshot = new ArrayList<InfluxDbSourceSplit>(pendingSplits.size() + 1);
        if (split != null) {
            snapshot.add(split);
        }
        snapshot.addAll(pendingSplits);
        return snapshot;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return available;
    }

    @Override
    public void addSplits(List<InfluxDbSourceSplit> splits) {
        for (InfluxDbSourceSplit candidate : splits) {
            candidate.state().validateFor("InfluxDB Source", config.cursorType().name(), config.cursorField(), config.idField());
            pendingSplits.addLast(candidate);
        }
        if (split == null && !pendingSplits.isEmpty()) {
            available.complete(null);
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
        if (split == null) {
            available.complete(null);
        }
    }

    @Override
    public void close() {
        started = false;
        records.clear();
        pendingSplits.clear();
        available.complete(null);
    }
}
