package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;

/** At-least-once sink. External writes complete before the snapshot is acknowledged. */
abstract class CheckpointedBatchSink extends RichSinkFunction<DataEntity>
        implements CheckpointedFunction, CheckpointListener {
    private static final long serialVersionUID = 1L;

    private final int batchSize;
    private final long flushIntervalMillis;
    private transient List<DataEntity> buffer;
    private transient long lastFlushAt;
    private transient Counter recordsFlushed;
    private transient Counter checkpointFlushes;
    private transient Counter writeFailures;

    CheckpointedBatchSink(int batchSize, long flushIntervalMillis) {
        this.batchSize = batchSize;
        this.flushIntervalMillis = flushIntervalMillis;
    }

    @Override
    public void open(OpenContext context) throws Exception {
        buffer = new ArrayList<>();
        lastFlushAt = System.currentTimeMillis();
        recordsFlushed = counter("records_flushed");
        checkpointFlushes = counter("checkpoint_flushes");
        writeFailures = counter("write_failures");
    }

    final Counter counter(String name) {
        try {
            return getRuntimeContext().getMetricGroup().counter(name);
        } catch (IllegalStateException noRuntimeContext) {
            // Directly constructed sinks can run outside a Flink task.
            return new SimpleCounter();
        }
    }

    @Override
    public final synchronized void invoke(DataEntity value, Context context) throws Exception {
        buffer.add(value);
        if (buffer.size() >= batchSize || System.currentTimeMillis() - lastFlushAt >= flushIntervalMillis) {
            flush();
        }
    }

    @Override
    public final void initializeState(FunctionInitializationContext context) {
        // Upstream replay restores records after the last completed snapshot.
    }

    @Override
    public final synchronized void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (buffer != null) {
            flush();
            checkpointFlushes.inc();
        }
    }

    @Override
    public final void notifyCheckpointComplete(long checkpointId) {
        // The snapshot already flushed the batch.
    }

    @Override
    public synchronized void close() throws Exception {
        if (buffer != null) {
            flush();
        }
    }

    final synchronized int bufferedRecordCount() {
        return buffer == null ? 0 : buffer.size();
    }

    private void flush() throws Exception {
        if (buffer.isEmpty()) {
            return;
        }
        List<DataEntity> records = List.copyOf(buffer);
        try {
            writeBatch(records);
        } catch (Exception failure) {
            writeFailures.inc();
            throw failure;
        }
        buffer.clear();
        recordsFlushed.inc(records.size());
        lastFlushAt = System.currentTimeMillis();
    }

    abstract void writeBatch(List<DataEntity> records) throws Exception;
}
