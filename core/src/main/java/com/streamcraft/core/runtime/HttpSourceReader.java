package com.streamcraft.core.runtime;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.HttpSource.Position;
import com.streamcraft.core.runtime.HttpSource.Split;
import com.streamcraft.shared.fields.FieldPathSupport;
import com.streamcraft.shared.http.HttpSourceConfig;
import com.streamcraft.shared.http.HttpSourceConfig.PaginationMode;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.core.io.InputStatus;

final class HttpSourceReader implements SourceReader<DataEntity, Split> {
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Configuration PATHS = Configuration.builder().jsonProvider(new JacksonJsonProvider(JSON)).build();
    private final HttpSourceConfig config;
    private final HttpTransport transport;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "http-source-fetch");
        thread.setDaemon(true);
        return thread;
    });
    private final ArrayDeque<Map<String, Object>> unread = new ArrayDeque<>();
    private Position position;
    private boolean noMoreSplits;
    private CompletableFuture<Void> available = new CompletableFuture<>();
    private CompletableFuture<Split> page;

    HttpSourceReader(HttpSourceConfig config) {
        this.config = config;
        this.transport = new HttpTransport(config.request());
    }

    @Override
    public void start() { }

    @Override
    public void addSplits(List<Split> splits) {
        for (Split split : splits) {
            if (position != null) {
                throw new IllegalStateException("HTTP source supports only a single split.");
            }
            position = split.position();
            unread.addAll(split.unread());
            available.complete(null);
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
        if (position == null) {
            available.complete(null);
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        return available;
    }

    @Override
    public InputStatus pollNext(ReaderOutput<DataEntity> output) throws Exception {
        if (position == null) {
            return noMoreSplits ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }
        if (page != null) {
            if (!page.isDone()) {
                return InputStatus.NOTHING_AVAILABLE;
            }
            Split result;
            try {
                result = page.get();
            } catch (ExecutionException failure) {
                throw new IOException("HTTP source fetch failed.", failure.getCause());
            }
            page = null;
            position = result.position();
            unread.addAll(result.unread());
        }
        if (!unread.isEmpty()) {
            output.collect(entity(unread.getFirst()));
            unread.removeFirst();
            return InputStatus.MORE_AVAILABLE;
        }
        if (finished()) {
            return InputStatus.END_OF_INPUT;
        }
        // Only the mailbox thread changes position and unread. An in-flight request is replayable on recovery.
        Position request = position;
        long delay = request.poll() > 0 && request.pageIndex() == 0 ? config.pollIntervalMillis() : 0;
        CompletableFuture<Split> fetch = new CompletableFuture<>();
        page = fetch;
        available = fetch.handle((result, failure) -> null);
        worker.schedule(() -> {
            try {
                fetch.complete(load(request));
            } catch (Throwable failure) {
                fetch.completeExceptionally(failure);
            }
        }, delay, TimeUnit.MILLISECONDS);
        return InputStatus.NOTHING_AVAILABLE;
    }

    private boolean finished() {
        return config.maxPolls() > 0 && position.poll() >= config.maxPolls();
    }

    @Override
    public List<Split> snapshotState(long checkpointId) {
        if (position == null || (finished() && unread.isEmpty())) {
            return List.of();
        }
        return List.of(new Split(position, List.copyOf(unread)));
    }

    @Override
    public void close() {
        worker.shutdownNow();
        available.complete(null);
    }

    private Split load(Position request) throws IOException, InterruptedException {
        Map<String, String> params = new LinkedHashMap<>();
        if (config.paginationMode() == PaginationMode.PAGE_NUMBER) {
            params.put(config.pageParam(), Long.toString((long) config.startPage() + request.pageIndex()));
            params.put(config.pageSizeParam(), Integer.toString(config.pageSize()));
        } else if (config.paginationMode() == PaginationMode.CURSOR && !request.cursor().isEmpty()) {
            params.put(config.cursorParam(), request.cursor());
        }
        String response = transport.send(params, config.body(), Map.of(), true);
        if (response.isBlank()) {
            return new Split(nextPoll(request), List.of());
        }
        Object document;
        Object result;
        try {
            document = JSON.readValue(response, Object.class);
            result = JsonPath.compile(config.resultPath()).read(document, PATHS);
        } catch (IOException | RuntimeException invalid) {
            throw new IOException("HTTP source requires valid JSON matching resultPath.");
        }
        List<Map<String, Object>> rows = rows(result);
        int nextIndex = request.pageIndex() + 1;
        Position next = nextPoll(request);
        if (nextIndex < config.maxPages() && hasMore(document, rows.size())) {
            if (config.paginationMode() == PaginationMode.PAGE_NUMBER) {
                next = new Position(request.poll(), nextIndex, "");
            } else if (config.paginationMode() == PaginationMode.CURSOR) {
                String cursor = nextCursor(document);
                if (!cursor.isBlank()) {
                    if (request.cursor().equals(cursor)) {
                        throw new IOException("HTTP source cursor did not advance.");
                    }
                    next = new Position(request.poll(), nextIndex, cursor);
                }
            }
        }
        return new Split(next, rows);
    }

    private Position nextPoll(Position current) {
        return new Position(current.poll() + 1, 0, config.initialCursor());
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> rows(Object result) throws IOException {
        if (result instanceof Map<?, ?> row) {
            return List.of((Map<String, Object>) row);
        }
        if (result instanceof List<?> items && items.stream().allMatch(Map.class::isInstance)) {
            return (List<Map<String, Object>>) items;
        }
        throw new IOException("HTTP resultPath must select an object or an array of objects.");
    }

    private boolean hasMore(Object document, int rowCount) throws IOException {
        if (config.hasMorePath().isEmpty()) {
            return config.paginationMode() == PaginationMode.CURSOR
                    || (config.paginationMode() == PaginationMode.PAGE_NUMBER && rowCount >= config.pageSize());
        }
        try {
            Object value = JsonPath.compile(config.hasMorePath()).read(document, PATHS);
            if (value instanceof Boolean more) {
                return more;
            }
        } catch (RuntimeException invalid) {
            throw new IOException("HTTP hasMorePath lookup failed.");
        }
        throw new IOException("HTTP hasMorePath must select a boolean.");
    }

    private String nextCursor(Object document) throws IOException {
        Object cursor;
        try {
            cursor = JsonPath.compile(config.nextCursorPath()).read(document, PATHS);
        } catch (PathNotFoundException end) {
            return "";
        } catch (RuntimeException invalid) {
            throw new IOException("HTTP nextCursorPath lookup failed.");
        }
        if (cursor == null) {
            return "";
        }
        if (cursor instanceof String || cursor instanceof Number) {
            return cursor.toString();
        }
        throw new IOException("HTTP nextCursorPath must select a string or number.");
    }

    private DataEntity entity(Map<String, Object> row) {
        Object id = FieldPathSupport.lookup(row, config.idField()).value();
        Object time = FieldPathSupport.lookup(row, config.timestampField()).value();
        return new DataEntity(id == null ? UUID.randomUUID().toString() : id.toString(), timestamp(time), row, Map.of());
    }

    private static long timestamp(Object value) {
        if (value == null) {
            return System.currentTimeMillis();
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(value.toString());
        } catch (NumberFormatException ignored) {
            try {
                return Instant.parse(value.toString()).toEpochMilli();
            } catch (RuntimeException invalid) {
                throw new IllegalArgumentException("HTTP timestampField must be epoch milliseconds or an ISO instant.");
            }
        }
    }
}
