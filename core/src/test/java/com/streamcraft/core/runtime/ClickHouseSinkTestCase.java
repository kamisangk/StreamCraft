package com.streamcraft.core.runtime;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.shared.clickhouse.ClickHouseSinkConfig;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ClickHouseSinkTestCase extends WarehouseSinkFixture {

    @Test
    void clickHouseInsertsOnlyFieldsAsJsonLinesOnBatchCheckpointAndFinish() throws Exception {
        try (Server server = new Server(ok(""), ok(""), ok(""))) {
            var sink = clickHouse(config().put("host", server.url()).put("bulkSize", 2));
            sink.invoke(entity(1), null);
            assertEquals(0, server.requests.size());
            sink.invoke(entity(2), null);
            assertEquals(1, server.requests.size());
            Request first = server.requests.get(0);
            assertEquals("POST", first.method());
            assertEquals("application/x-ndjson", first.headers().getFirst("Content-Type"));
            assertEquals(BASIC, first.headers().getFirst("Authorization"));
            assertEquals("wait_end_of_query=1&query=INSERT INTO `warehouse`.`orders` FORMAT JSONEachRow",
                    URLDecoder.decode(first.uri().getRawQuery(), UTF_8));
            assertEquals("{\"id\":1}\n{\"id\":2}\n", first.body());

            sink.invoke(entity(3), null);
            sink.snapshotState(null);
            assertEquals("{\"id\":3}\n", server.requests.get(1).body());
            sink.snapshotState(null);
            sink.invoke(entity(4), null);
            sink.finish();
            sink.close();
            assertEquals(3, server.requests.size());
            assertEquals("{\"id\":4}\n", server.requests.get(2).body());
        }
    }

    @Test
    void projectsColumnsAndSplitsByUtf8BytesBeforeTheRowLimit() throws Exception {
        try (Server server = new Server(ok(""), ok(""))) {
            String line = "{\"name\":\"中文\"}\n";
            ObjectNode options = config().put("host", server.url()).put("asyncInsert", true)
                    .put("retryBackoffMillis", 0).put("maxBatchBytes", line.getBytes(UTF_8).length + 1);
            options.putArray("fields").add("name");
            var sink = clickHouse(options);
            var row = new DataEntity("1", 1, Map.of("id", 7, "name", "中文"), Map.of());
            sink.invoke(row, null);
            sink.invoke(row, null);
            assertEquals(1, server.requests.size());
            assertEquals(line, server.requests.get(0).body());
            assertEquals("wait_end_of_query=1&async_insert=1&wait_for_async_insert=1&query=INSERT INTO `warehouse`.`orders` FORMAT JSONEachRow",
                    URLDecoder.decode(server.requests.get(0).uri().getRawQuery(), UTF_8));
            assertThrows(IllegalArgumentException.class, () -> sink.invoke(entity(1), null));
            assertThrows(IllegalArgumentException.class, () -> sink.invoke(
                    new DataEntity("2", 2, Map.of("name", "中文超限"), Map.of()), null));
            sink.close();
            assertEquals(line, server.requests.get(1).body());
            assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(options.put("maxBatchBytes", -1)));
        }
    }

    @Test
    void clickHouseRetriesTransientHttpFailuresAndRetainsFailedSnapshot() throws Exception {
        try (Server server = new Server(error(503), error(429), ok(""))) {
            var sink = clickHouse(config().put("host", server.url()).put("maxRetries", 1));
            sink.invoke(entity(1), null);
            assertThrows(IOException.class, () -> sink.snapshotState(null));
            assertEquals(2, server.requests.size());
            sink.snapshotState(null);
            assertEquals(3, server.requests.size());
            assertEquals(1, server.requests.stream().map(Request::body).distinct().count());
            sink.close();
        }
    }

    @Test
    void clickHouseFailsImmediatelyOnRejectionOrLateException() throws Exception {
        for (Response response : List.of(error(401), ok("Code: 117. DB::Exception: invalid JSON"))) {
            try (Server server = new Server(response)) {
                var sink = clickHouse(config().put("host", server.url()).put("bulkSize", 1));
                assertThrows(IllegalStateException.class, () -> sink.invoke(entity(1), null));
                sink.close();
                assertEquals(1, server.requests.size());
            }
        }
    }

    @Test
    void requestDeadlineAlsoCoversAStalledResponseBody() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        CountDownLatch release = new CountDownLatch(1);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().flush();
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try {
            var sink = clickHouse(config().put("host", "127.0.0.1:" + server.getAddress().getPort())
                    .put("requestTimeoutMillis", 250).put("maxRetries", 0));
            sink.invoke(entity(1), null);
            assertTimeout(Duration.ofSeconds(3), () -> assertThrows(IOException.class, () -> sink.snapshotState(null)));
            sink.close();
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void parsesSeaTunnelEndpointsAndValidatesIdentifiersCredentialsAndLimits() {
        var click = ClickHouseSinkConfig.parse(config().put("host", "node:8123/"));
        assertEquals("http://node:8123", click.host());
        assertEquals(20_000, click.bulkSize());
        assertEquals(30000, click.write().requestTimeoutMillis());
        assertFalse(click.toString().contains("secret"));
        for (String host : List.of("", "file:///tmp", "http://admin:pw@host", "host/path", "host:99999", "host?x=y")) {
            assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(config().put("host", host)));
        }
        ObjectNode valid = config().put("host", "http://host:8123");
        assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(valid.deepCopy().put("table", "a` ;")));
        assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(valid.deepCopy().put("maxRetries", -1)));
        for (String field : List.of("bulkSize", "requestTimeoutMillis", "connectTimeoutMillis", "flushIntervalMillis")) {
            assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(valid.deepCopy().put(field, 0)));
            assertThrows(IllegalArgumentException.class, () -> ClickHouseSinkConfig.parse(valid.deepCopy().put(field, 1.5)));
        }
    }

    private static WarehouseJsonSink clickHouse(ObjectNode config) {
        var sink = new ClickHouseSinkFactory.ClickHouseSinkFunction(ClickHouseSinkConfig.parse(config));
        sink.open(null);
        return sink;
    }
}

abstract class WarehouseSinkFixture {
    private static final ObjectMapper JSON = new ObjectMapper();
    static final String BASIC = "Basic " + Base64.getEncoder().encodeToString("writer: secret ".getBytes(UTF_8));

    static ObjectNode config() {
        return JSON.createObjectNode().put("database", "warehouse").put("table", "orders")
                .put("username", "writer").put("password", " secret ");
    }

    static DataEntity entity(int id) {
        return new DataEntity("source-id", id, Map.of("id", id), Map.of("source", "events"));
    }

    static Response ok(String body) {
        return new Response(200, body, null);
    }

    static Response error(int code) {
        return new Response(code, "failure", null);
    }

    record Response(int status, String body, String location) { }

    record Request(String method, URI uri, Headers headers, String body) {
        String label() {
            return headers.getFirst("label");
        }
    }

    static final class Server implements AutoCloseable {
        final List<Request> requests = new CopyOnWriteArrayList<>();
        final HttpServer server;

        Server(Response... responses) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI(),
                            exchange.getRequestHeaders(), new String(exchange.getRequestBody().readAllBytes(), UTF_8)));
                    Response response = requests.size() > responses.length ? error(400) : responses[requests.size() - 1];
                    if (response.location() != null) {
                        exchange.getResponseHeaders().set("Location", response.location());
                    }
                    byte[] bytes = response.body().getBytes(UTF_8);
                    exchange.sendResponseHeaders(response.status(), bytes.length);
                    exchange.getResponseBody().write(bytes);
                }
            });
            server.start();
        }

        String url() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
