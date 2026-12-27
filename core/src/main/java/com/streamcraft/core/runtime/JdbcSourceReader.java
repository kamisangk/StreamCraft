package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.JdbcRowFetcher.JdbcRecord;
import com.streamcraft.shared.jdbc.JdbcSourceConfig;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;

final class JdbcSourceReader implements SourceReader<DataEntity, JdbcSourceSplit> {

    private final SourceReaderContext context;
    private final JdbcSourceConfig config;
    private final JdbcRowFetcher fetcher;
    private final ArrayDeque<JdbcSourceSplit> pendingSplits = new ArrayDeque<>();
    private JdbcSourceSplit split;
    private JdbcRowFetcher.Page page;
    private boolean started;
    private boolean noMoreSplits;
    private int polls;
    private long nextPollAtMillis;

    JdbcSourceReader(SourceReaderContext context, JdbcSourceConfig config) {
        this.context = context;
        this.config = config;
        this.fetcher = new JdbcRowFetcher(config);
    }

    @Override
    public void start() {
        started = true;
        context.sendSplitRequest();
    }

    @Override
    public InputStatus pollNext(ReaderOutput<DataEntity> output) throws Exception {
        if (!started || System.currentTimeMillis() < nextPollAtMillis) {
            return InputStatus.NOTHING_AVAILABLE;
        }
        if (page != null && page.rows().isEmpty()) {
            if (page.finished()) {
                if (config.readMode() == JdbcSourceConfig.ReadMode.FULL) {
                    split = null;
                    activateNextSplit();
                } else if (config.maxPolls() > 0 && polls >= config.maxPolls()) {
                    return InputStatus.END_OF_INPUT;
                }
            }
            page = null;
        }
        if (split == null) {
            return noMoreSplits ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }
        if (page == null) {
            page = fetcher.fetch(split);
            if (page.finished()) {
                polls++;
            }
            if (page.rows().isEmpty()) {
                if (config.readMode() == JdbcSourceConfig.ReadMode.INCREMENTAL
                        && (config.maxPolls() == 0 || polls < config.maxPolls())) {
                    nextPollAtMillis = System.currentTimeMillis() + config.pollIntervalMillis();
                    return InputStatus.NOTHING_AVAILABLE;
                }
                return InputStatus.MORE_AVAILABLE;
            }
        }
        emitOne(output);
        return InputStatus.MORE_AVAILABLE;
    }

    @Override
    public List<JdbcSourceSplit> snapshotState(long checkpointId) {
        List<JdbcSourceSplit> snapshot = new ArrayList<>(1 + pendingSplits.size());
        if (split != null) snapshot.add(split);
        snapshot.addAll(pendingSplits);
        return snapshot;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        long delay = nextPollAtMillis - System.currentTimeMillis();
        if (delay <= 0) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.runAsync(() -> {}, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS));
    }

    @Override
    public void addSplits(List<JdbcSourceSplit> splits) {
        for (JdbcSourceSplit candidate : splits) {
            candidate.state().validateFor("JDBC Source", config.cursorType().name(), config.cursorField(), config.idField());
            pendingSplits.addLast(candidate);
        }
        activateNextSplit();
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
    }

    @Override
    public void close() throws Exception {
        fetcher.close();
    }

    private void activateNextSplit() {
        if (split == null && !pendingSplits.isEmpty()) {
            split = pendingSplits.removeFirst();
            polls = 0;
            nextPollAtMillis = 0L;
        }
    }

    private void emitOne(ReaderOutput<DataEntity> output) {
        JdbcRecord record = page.rows().getFirst();
        output.collect(record.entity());
        page.rows().removeFirst();
        if (config.readMode() == JdbcSourceConfig.ReadMode.INCREMENTAL && record.cursorValue() != null) {
            // The resume predicate is exclusive. Replay unfinished groups of equal keys on restore.
            JdbcRecord next = page.rows().isEmpty() ? page.lookahead() : page.rows().getFirst();
            if (next != null && record.cursorValue().equals(next.cursorValue())
                    && Objects.equals(record.uniqueId(), next.uniqueId())) {
                return;
            }
            split = new JdbcSourceSplit(
                    split.splitId(),
                    new IncrementalSourceState(
                            config.cursorType().name(),
                            config.cursorField(),
                            record.cursorValue(),
                            config.idField().isBlank() ? null : config.idField(),
                            config.idField().isBlank() ? null : record.uniqueId()));
        }
    }

}
