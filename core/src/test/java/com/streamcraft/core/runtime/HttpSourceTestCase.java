package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.core.runtime.HttpSource.Split;
import com.streamcraft.shared.http.HttpSourceConfig;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpSourceTestCase {
    private HttpServer server;
    private ObjectNode config;
    private final List<DataEntity> output = new ArrayList<>();

    @BeforeEach
    void setup() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        config = new ObjectMapper().createObjectNode().put("url", "http://127.0.0.1:" + server.getAddress().getPort())
                .put("idField", "id").put("retryBackoffMillis", 0);
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void restoresUnreadPageThenRequestsNextPageAndCompletesTwoPolls() throws Exception {
        List<String> requests = new CopyOnWriteArrayList<>();
        server.createContext("/", exchange -> {
            String query = exchange.getRequestURI().getRawQuery();
            requests.add(exchange.getRequestMethod() + " " + query);
            respond(exchange, 200, query.contains("page=0") ? """
                    {"data":[{"id":1,"t":"1970-01-01T00:00:01Z"},{"id":2,"t":2000}]}
                    """ : "{\"data\":[{\"id\":3}]}");
        });
        config.put("paginationMode", "PAGE_NUMBER").put("pageSize", 2).put("startPage", 0)
                .put("maxPolls", 2).put("pollIntervalMillis", 1).put("timestampField", "t").put("resultPath", "$.data");
        HttpSource source = new HttpSource(HttpSourceConfig.parse(config));
        Split split = source.createEnumerator(null).snapshotState(0).split();
        try (HttpSourceReader reader = reader(split)) {
            assertEquals(InputStatus.MORE_AVAILABLE, next(reader));
            split = reader.snapshotState(1).get(0);
            assertEquals(1, split.unread().size());
            assertEquals(1, split.position().pageIndex());
        }
        var serializer = source.getSplitSerializer();
        byte[] bytes = serializer.serialize(split);
        assertThrows(IOException.class, () -> serializer.deserialize(99, bytes));
        assertThrows(IOException.class, () -> serializer.deserialize(1, new byte[]{1}));
        try (HttpSourceReader restored = reader(serializer.deserialize(serializer.getVersion(), bytes))) {
            drain(restored);
            assertTrue(restored.snapshotState(2).isEmpty());
        }
        assertEquals(List.of("1", "2", "3", "1", "2", "3"), output.stream().map(DataEntity::id).toList());
        assertEquals(1000L, output.get(0).timestamp());
        assertEquals(2000L, output.get(1).timestamp());
        assertEquals(List.of("GET page=0&size=2", "GET page=1&size=2", "GET page=0&size=2", "GET page=1&size=2"), requests);
    }

    @Test
    void followsCursorAcrossEmptyPageWithAuthenticatedPostAndRetry() throws Exception {
        List<String> requests = new CopyOnWriteArrayList<>();
        server.createContext("/", exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawQuery() + " "
                    + exchange.getRequestHeaders().getFirst("Authorization") + " "
                    + exchange.getRequestHeaders().getFirst("X-Test") + " "
                    + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            switch (requests.size()) {
                case 1 -> respond(exchange, 429, "slow down");
                case 2 -> respond(exchange, 200, "{\"items\":[],\"nextCursor\":\"a+b&c\"}");
                default -> respond(exchange, 200, "{\"items\":{\"id\":9}}");
            }
        });
        config.put("paginationMode", "CURSOR").put("method", "POST").put("resultPath", "$.items")
                .put("authType", "BEARER").put("bearerToken", "test").put("body", "{\"x\":42}");
        config.putObject("headers").put("X-Test", "yes");
        config.putObject("queryParams").put("q", "a b");
        try (HttpSourceReader reader = reader(initial())) {
            drain(reader);
        }
        String first = "POST q=a%20b Bearer test yes {\"x\":42}";
        assertEquals(List.of(first, first, first.replace("a%20b", "a%20b&cursor=a%2Bb%26c")), requests);
        assertEquals("9", output.get(0).id());
    }

    @Test
    void rejectsInvalidConfigAndSanitizesPermanentFailure() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            respond(exchange, 403, "secret-response");
        });
        for (ObjectNode invalid : List.of(config.deepCopy().put("method", "DELETE"),
                config.deepCopy().put("authType", "BASIC"), config.deepCopy().put("resultPath", "$["),
                config.deepCopy().put("url", "https://user@host"), config.deepCopy().put("pageSize", 0),
                config.deepCopy().put("headers", "secret"), config.deepCopy().put("maxRetries", 11))) {
            var error = assertThrows(IllegalArgumentException.class, () -> HttpSourceConfig.parse(invalid));
            assertFalse(error.toString().contains("secret"));
        }
        config.putObject("queryParams").put("key", "secret");
        try (HttpSourceReader reader = reader(initial())) {
            IOException failure = assertThrows(IOException.class, () -> next(reader));
            assertTrue(failure.getCause().getMessage().contains("403"));
            assertFalse(failure.getCause().toString().contains("secret"));
            assertEquals(1, requests.get());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void factoryUsesSingleReaderAndEnumeratorRestoresReturnedSplit() throws Exception {
        try (var environment = StreamExecutionEnvironment.getExecutionEnvironment()) {
            var node = new PipelineNode("http", "read", null, null, config);
            assertEquals(1, new HttpSourceFactory().create(environment, node).getParallelism());
        }
        List<String> calls = new ArrayList<>();
        var context = (SplitEnumeratorContext<Split>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SplitEnumeratorContext.class}, (proxy, method, args) -> {
                    calls.add(method.getName());
                    return null;
                });
        HttpSource source = new HttpSource(HttpSourceConfig.parse(config));
        var enumerator = source.createEnumerator(context);
        enumerator.addReader(0);
        assertEquals(new HttpSource.Pending(null), enumerator.snapshotState(1));
        var serializer = source.getEnumeratorCheckpointSerializer();
        enumerator.addSplitsBack(List.of(initial()), 0);
        var restored = source.restoreEnumerator(context, serializer.deserialize(serializer.getVersion(),
                serializer.serialize(enumerator.snapshotState(2))));
        restored.addReader(0);
        assertEquals(List.of("assignSplit", "signalNoMoreSplits", "assignSplit", "signalNoMoreSplits"), calls);
    }

    @Test
    void explicitFlagContinuesShortPageAndStopsFullPageBeforeRestoringUnreadRows() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/", exchange -> respond(exchange, 200, requests.incrementAndGet() == 1
                ? "{\"items\":[{\"id\":1}],\"more\":true}"
                : "{\"items\":[{\"id\":2},{\"id\":3}],\"more\":false}"));
        config.put("paginationMode", "PAGE_NUMBER").put("pageSize", 2).put("resultPath", "$.items")
                .put("hasMorePath", "$.more");
        Split split;
        try (var reader = reader(initial())) {
            assertEquals(InputStatus.MORE_AVAILABLE, next(reader));
            assertEquals(InputStatus.MORE_AVAILABLE, next(reader));
            split = reader.snapshotState(1).get(0);
            assertEquals(1, split.position().poll());
            assertEquals(1, split.unread().size());
        }
        try (var restored = reader(split)) {
            drain(restored);
        }
        assertEquals(List.of("1", "2", "3"), output.stream().map(DataEntity::id).toList());
        assertEquals(2, requests.get());
    }

    @Test
    void falseFlagStopsBeforeRepeatedCursorAndInvalidFlagFailsWithoutAdvancing() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/", exchange -> respond(exchange, 200, requests.incrementAndGet() == 1
                ? "{\"items\":[],\"nextCursor\":\"same\",\"more\":false}"
                : "{\"items\":[],\"more\":\"secret\"}"));
        config.put("hasMorePath", "$.more");
        assertThrows(IllegalArgumentException.class, () -> HttpSourceConfig.parse(config));
        config.put("paginationMode", "CURSOR").put("initialCursor", "same").put("resultPath", "$.items");
        assertThrows(IllegalArgumentException.class, () -> HttpSourceConfig.parse(config.deepCopy().put("hasMorePath", "$[")));
        try (var reader = reader(initial())) {
            drain(reader);
        }
        assertEquals(1, requests.get());
        Split start = initial();
        try (var reader = reader(start)) {
            var error = assertThrows(IOException.class, () -> next(reader));
            assertTrue(error.getCause().getMessage().contains("hasMorePath"));
            assertFalse(error.getCause().toString().contains("secret"));
            assertEquals(List.of(start), reader.snapshotState(1));
        }
    }

    @Test
    void limitsChunkedResponsesByUtf8BytesAndDoesNotRetrySizeFailures() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        byte[] bytes = "{\"id\":\"\u00e9\"}".getBytes(StandardCharsets.UTF_8);
        server.createContext("/", exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write(bytes, 0, 4);
                exchange.getResponseBody().flush();
                exchange.getResponseBody().write(bytes, 4, bytes.length - 4);
            }
        });
        config.put("maxResponseBytes", bytes.length);
        try (var reader = reader(initial())) {
            drain(reader);
        }
        assertEquals("\u00e9", output.get(0).id());
        config.put("maxResponseBytes", bytes.length - 1);
        try (var reader = reader(initial())) {
            var error = assertThrows(IOException.class, () -> next(reader));
            assertTrue(error.getCause().getMessage().contains("maxResponseBytes"));
        }
        assertEquals(2, requests.get());
    }

    @Test
    void emptyRetryListDisables429Retry() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            respond(exchange, 429, "slow down");
        });
        config.putArray("retryStatusCodes");
        try (var reader = reader(initial())) {
            assertThrows(IOException.class, () -> next(reader));
        }
        assertEquals(1, requests.get());
    }

    private Split initial() throws Exception {
        return new HttpSource(HttpSourceConfig.parse(config)).createEnumerator(null).snapshotState(0).split();
    }

    private HttpSourceReader reader(Split split) {
        var reader = new HttpSourceReader(HttpSourceConfig.parse(config));
        reader.start();
        var available = reader.isAvailable();
        reader.addSplits(List.of(split));
        assertTrue(available.isDone());
        reader.notifyNoMoreSplits();
        return reader;
    }

    private void drain(HttpSourceReader reader) throws Exception {
        while (next(reader) != InputStatus.END_OF_INPUT) {
            assertTrue(output.size() < 20, "source did not terminate");
        }
    }

    @SuppressWarnings("unchecked")
    private InputStatus next(HttpSourceReader reader) throws Exception {
        var target = (ReaderOutput<DataEntity>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{ReaderOutput.class}, (proxy, method, args) -> {
                    if (method.getName().equals("collect")) {
                        output.add((DataEntity) args[0]);
                    }
                    return null;
                });
        InputStatus status;
        do {
            reader.isAvailable().get(5, TimeUnit.SECONDS);
            status = reader.pollNext(target);
        } while (status == InputStatus.NOTHING_AVAILABLE);
        return status;
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        try (exchange) {
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        }
    }
}
