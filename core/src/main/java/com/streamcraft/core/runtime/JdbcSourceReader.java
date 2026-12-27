package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.JdbcRowFetcher.JdbcRecord;
import com.streamcraft.shared.jdbc.JdbcSourceConfig;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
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
    private boolean workerStarted;
    private boolean noMoreSplits;
    private int polls;
    private final ScheduledExecutorService worker;
    private CompletableFuture<Void> available = new CompletableFuture<>();
    private CompletableFuture<JdbcRowFetcher.Page> request;
    private final CompletableFuture<Void> closed = new CompletableFuture<>();

    JdbcSourceReader(SourceReaderContext context, JdbcSourceConfig config) {
        this.context = context;
        this.config = config;
        this.fetcher = new JdbcRowFetcher(config);
        this.worker = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(() -> {
                // Only the fetch thread closes its cursor, including when shutdown interrupts a slow query.
                try (fetcher) {
                    task.run();
                } catch (Exception failure) {
                    closed.completeExceptionally(failure);
                    return;
                }
                closed.complete(null);
            }, "jdbc-source-fetch");
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public void start() {
        started = true;
        context.sendSplitRequest();
        activateNextSplit();
    }

    @Override
    public InputStatus pollNext(ReaderOutput<DataEntity> output) throws Exception {
        if (worker.isShutdown()) {
            return InputStatus.END_OF_INPUT;
        }
        if (split == null) {
            return noMoreSplits ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }
        if (request != null) {
            if (!available.isDone()) {
                return InputStatus.NOTHING_AVAILABLE;
            }
            page = request.get();
            request = null;
        }
        if (page == null) {
            return InputStatus.END_OF_INPUT;
        }
        boolean emptyQuery = page.rows().isEmpty();
        if (!emptyQuery) {
            emitOne(output);
            if (!page.rows().isEmpty()) {
                return InputStatus.MORE_AVAILABLE;
            }
        }
        boolean finished = page.finished();
        page = null;
        if (!finished) {
            scheduleFetch(0);
        } else if (config.readMode() == JdbcSourceConfig.ReadMode.FULL) {
            split = null;
            available = new CompletableFuture<>();
            activateNextSplit();
        } else if (config.maxPolls() == 0 || ++polls < config.maxPolls()) {
            scheduleFetch(emptyQuery ? config.pollIntervalMillis() : 0);
        } else {
            return InputStatus.MORE_AVAILABLE;
        }
        return available.isDone() ? InputStatus.MORE_AVAILABLE : InputStatus.NOTHING_AVAILABLE;
    }

    private void scheduleFetch(long delayMillis) {
        // Capture the immutable emitted position. The mailbox alone updates split and drains the page.
        JdbcSourceSplit current = split;
        CompletableFuture<JdbcRowFetcher.Page> fetch = new CompletableFuture<>();
        request = fetch;
        if (available.isDone()) {
            available = new CompletableFuture<>();
        }
        CompletableFuture<Void> signal = available;
        workerStarted = true;
        worker.schedule(() -> {
            try {
                fetch.complete(fetcher.fetch(current));
            } catch (Throwable failure) {
                fetch.completeExceptionally(failure);
            } finally {
                signal.complete(null);
            }
        }, delayMillis, TimeUnit.MILLISECONDS);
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
        return available;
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
        if (split == null) {
            available.complete(null);
        }
    }

    @Override
    public void close() throws Exception {
        worker.shutdownNow();
        available.complete(null);
        if (request != null && !request.isDone()) {
            fetcher.cancel();
        }
        if (workerStarted) {
            closed.get(5, TimeUnit.SECONDS);
        }
    }

    private void activateNextSplit() {
        if (!started || split != null) {
            return;
        }
        split = pendingSplits.pollFirst();
        if (split != null) {
            polls = 0;
            scheduleFetch(0);
        } else if (noMoreSplits) {
            available.complete(null);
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
