package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.warehouse.WarehouseSinkConfig;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;

/** At-least-once writes. Only acknowledged batches may cross a checkpoint barrier. */
abstract class WarehouseJsonSink extends RichSinkFunction<DataEntity> implements CheckpointedFunction {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper JSON = new ObjectMapper();

    private final WarehouseSinkConfig write;
    private final int batchSize;
    private transient HttpClient client;
    private transient String authorization;
    private transient ByteArrayOutputStream buffer;
    private transient int rows;
    private transient boolean pending;
    private transient ScheduledFuture<?> timer;

    WarehouseJsonSink(WarehouseSinkConfig write, int batchSize) {
        this.write = write;
        this.batchSize = batchSize;
    }

    @Override
    public void open(OpenContext context) {
        buffer = new ByteArrayOutputStream();
        client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(write.connectTimeoutMillis()))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        authorization = "Basic " + Base64.getEncoder().encodeToString(
                (write.username() + ":" + write.password()).getBytes(StandardCharsets.UTF_8));
        if (context != null && getRuntimeContext() instanceof StreamingRuntimeContext streaming) {
            int interval = write.flushIntervalMillis();
            // Run in the task mailbox so timer failures fail the task even on idle streams.
            timer = streaming.getProcessingTimeService().scheduleWithFixedDelay(time -> flush(), interval, interval);
        }
    }

    @Override
    public void invoke(DataEntity entity, Context context) throws Exception {
        if (pending) {
            // A failed snapshot may be retried. Keep its batch and label immutable until acknowledged.
            flush();
        }
        byte[] line = JSON.writeValueAsBytes(project(entity.fields()));
        int limit = write.maxBatchBytes();
        if (limit > 0) {
            if (line.length >= limit) {
                throw new IllegalArgumentException("JSON row including newline exceeds maxBatchBytes " + limit);
            }
            if (buffer.size() + (long) line.length + 1 > limit) flush();
        }
        buffer.writeBytes(line);
        buffer.write('\n');
        rows++;
        if (rows >= batchSize || buffer.size() == limit) {
            flush();
        }
    }

    private Map<String, Object> project(Map<String, Object> fields) {
        if (write.fields().isEmpty()) return fields;
        Map<String, Object> selected = new LinkedHashMap<>();
        for (String name : write.fields()) {
            if (!fields.containsKey(name)) throw new IllegalArgumentException("Missing warehouse field: " + name);
            selected.put(name, fields.get(name));
        }
        return selected;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // All unacknowledged rows are replayed by the upstream operators after recovery.
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        flush();
    }

    @Override
    public void finish() throws Exception {
        flush();
    }

    @Override
    public void close() throws Exception {
        if (timer != null) {
            timer.cancel(false);
        }
        if (!pending) {
            flush();
        }
    }

    private void flush() throws Exception {
        if (rows == 0) {
            return;
        }
        pending = true;
        byte[] body = buffer.toByteArray();
        for (int attempt = 0; ; attempt++) {
            try {
                sendBatch(body, rows, attempt);
                break;
            } catch (IOException transientFailure) {
                if (attempt >= write.maxRetries()) {
                    throw transientFailure;
                }
                long initial = write.retryBackoffMillis();
                Thread.sleep(Math.min(initial * 10, initial << attempt));
            }
        }
        buffer.reset();
        rows = 0;
        pending = false;
    }

    abstract void sendBatch(byte[] body, int rows, int attempt) throws IOException, InterruptedException;

    final HttpRequest.Builder request(URI uri) {
        return HttpRequest.newBuilder(uri)
                .timeout(Duration.ofMillis(write.requestTimeoutMillis()))
                .header("Authorization", authorization);
    }

    final HttpResponse<String> send(HttpRequest request) throws IOException, InterruptedException {
        HttpResponse<String> response = HttpRequestDeadline.send(client, request, write.requestTimeoutMillis());
        int status = response.statusCode();
        if (status == 408 || status == 429 || status / 100 == 5) {
            throw new IOException("Warehouse write failed with HTTP status " + status + ".");
        }
        return response;
    }
}
