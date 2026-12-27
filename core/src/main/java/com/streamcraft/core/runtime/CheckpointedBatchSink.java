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
    private final long maxBatchBytes;
    private transient long bufferedBytes;
    private transient List<DataEntity> buffer;
    private transient long lastFlushAt;
    private transient Counter recordsFlushed;
    private transient Counter checkpointFlushes;
    private transient Counter writeFailures;

    CheckpointedBatchSink(int batchSize, long flushIntervalMillis) {
        this(batchSize, flushIntervalMillis, 0L);
    }

    CheckpointedBatchSink(int batchSize, long flushIntervalMillis, long maxBatchBytes) {
        this.maxBatchBytes = maxBatchBytes;
        this.batchSize = batchSize;
        this.flushIntervalMillis = flushIntervalMillis;
    }

    @Override
    public void open(OpenContext context) throws Exception {
        buffer = new ArrayList<>();
        bufferedBytes = 0;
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
        if (maxBatchBytes > 0) {
            int bytes = recordBytes(value);
            if (bytes > maxBatchBytes) {
                throw new IllegalArgumentException("Record size " + bytes + " exceeds maxBatchBytes " + maxBatchBytes);
            }
            if (bufferedBytes + bytes > maxBatchBytes) {
                flush();
            }
            bufferedBytes += bytes;
        }
        buffer.add(value);
        if (buffer.size() >= batchSize || (maxBatchBytes > 0 && bufferedBytes >= maxBatchBytes)
                || System.currentTimeMillis() - lastFlushAt >= flushIntervalMillis) {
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
        bufferedBytes = 0;
        recordsFlushed.inc(records.size());
        lastFlushAt = System.currentTimeMillis();
    }

    int recordBytes(DataEntity record) {
        throw new UnsupportedOperationException("Byte-limited sinks must provide a record size.");
    }

    abstract void writeBatch(List<DataEntity> records) throws Exception;
}
