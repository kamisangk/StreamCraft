package com.streamcraft.core.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.runtime.HttpSinkFactory.HttpSinkFunction;
import com.streamcraft.shared.http.HttpSinkConfig;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpSinkTestCase {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private ObjectNode config;
    private volatile int status = 201;
    private volatile int firstStatus = 201;

    private record Request(String method, String query, String auth, String key, String contentType, String body) { }

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                var headers = exchange.getRequestHeaders();
                requests.add(new Request(exchange.getRequestMethod(), exchange.getRequestURI().getRawQuery(),
                        headers.getFirst("Authorization"), headers.getFirst("Idempotency-Key"),
                        headers.getFirst("Content-Type"),
                        new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                byte[] response = "private-response".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(requests.size() == 1 ? firstStatus : status, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        server.start();
        config = JSON.createObjectNode().put("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/?v=1")
                .put("retryBackoffMillis", 0);
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void retriesAndReplaysWithSameKeyAndTypedEscapedTemplate() throws Exception {
        firstStatus = 503;
        config.put("method", "PATCH").put("idempotencyKeyField", "meta.key").put("authType", "BASIC")
                .put("username", "u").put("password", "p").put("bodyTemplate", """
                        {"count":"${meta.count}","labels":["prefix ${name}","${missing}"],"item":"${meta}"}
                        """);
        config.putObject("queryParams").put("q", "a+b");
        String name = "a\"$1\\b\n";
        DataEntity row = new DataEntity("id", 0, Map.of("meta", Map.of("key", "order-1", "count", 7),
                "meta.count", 8, "name", name), Map.of());
        sink().invoke(row, null);
        sink().invoke(row, null);
        assertEquals(3, requests.size());
        Request request = requests.get(0);
        assertEquals(List.of(request, request, request), requests);
        assertEquals("PATCH", request.method());
        assertEquals("v=1&q=a%2Bb", request.query());
        assertEquals("Basic dTpw", request.auth());
        assertEquals("order-1", request.key());
        assertEquals("application/json", request.contentType());
        var body = JSON.readTree(request.body());
        assertTrue(body.get("count").isInt());
        assertEquals(8, body.get("count").intValue());
        assertEquals(7, body.at("/item/count").intValue());
        assertEquals("prefix " + name, body.at("/labels/0").asText());
        assertTrue(body.at("/labels/1").isNull());
    }

    @Test
    void sendsFieldsPerRecordAndStopsOnPermanentError() throws Exception {
        DataEntity row = new DataEntity("id", 1, Map.of("abc", 42), Map.of());
        var writer = sink();
        writer.invoke(row, null);
        status = 400;
        var error = assertThrows(IOException.class, () -> writer.invoke(row, null));
        assertTrue(error.getMessage().contains("400"));
        assertFalse(error.getMessage().contains("private-response"));
        assertEquals(2, requests.size());
        assertEquals("POST", requests.get(0).method());
        assertEquals("{\"abc\":42}", requests.get(0).body());
    }

    @Test
    void rejectsInvalidTemplateAndKeyThenLimitsRetries() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> HttpSinkConfig.parse(config.deepCopy().put("method", "GET")));
        assertThrows(IllegalArgumentException.class, () -> HttpSinkConfig.parse(config.deepCopy().put("bodyTemplate", "{")));
        config.put("method", "PUT").put("maxRetries", 1).put("idempotencyKeyField", "key");
        var writer = sink();
        var missing = new DataEntity("id", 1, Map.of(), Map.of());
        assertThrows(IllegalArgumentException.class, () -> writer.invoke(missing, null));
        assertTrue(requests.isEmpty());
        firstStatus = 429;
        status = 503;
        var error = assertThrows(IOException.class, () -> writer.invoke(missing.withField("key", 42), null));
        assertTrue(error.getMessage().contains("503"));
        assertEquals(2, requests.size());
        assertEquals("PUT", requests.get(0).method());
        assertEquals("42", requests.get(0).key());
    }

    @Test
    void rendersEachBatchItemAndFlushesPartialArraysAtSnapshotAndFinish() throws Exception {
        config.put("batchSize", 2).put("bodyTemplate", "{\"n\":\"${value}\"}");
        var writer = sink();
        var one = new DataEntity("id", 1, Map.of("value", 1), Map.of());
        writer.invoke(one, null);
        assertTrue(requests.isEmpty());
        writer.invoke(one.withField("value", 2), null);
        assertEquals("[{\"n\":1},{\"n\":2}]", requests.get(0).body());
        writer.invoke(one, null);
        writer.snapshotState(null);
        assertEquals("[{\"n\":1}]", requests.get(1).body());
        writer.invoke(one.withField("value", 3), null);
        writer.finish();
        assertEquals("[{\"n\":3}]", requests.get(2).body());
        writer.close();
        assertEquals(3, requests.size());
    }

    @Test
    void failedSnapshotKeepsBatchIntactAndExplicitRetryCodesReplaceDefaults() throws Exception {
        firstStatus = 503;
        config.put("batchSize", 3).putArray("retryStatusCodes").add(409);
        var writer = sink();
        var row = new DataEntity("id", 1, Map.of("value", 1), Map.of());
        writer.invoke(row, null);
        assertThrows(IOException.class, () -> writer.snapshotState(null));
        assertEquals(1, requests.size());
        writer.invoke(row.withField("value", 2), null);
        writer.close();
        assertEquals(3, requests.size());
        assertEquals(requests.get(0), requests.get(1));
        assertEquals("[{\"value\":2}]", requests.get(2).body());
    }

    @Test
    void retriesConfiguredConflictWithIdenticalBatchAndRejectsOversizeAckWithoutRetry() throws Exception {
        firstStatus = 409;
        config.put("batchSize", 2).put("retryStatusCodes", "[409]");
        var row = new DataEntity("id", 1, Map.of("value", 1), Map.of());
        var writer = sink();
        writer.invoke(row, null);
        writer.invoke(row, null);
        assertEquals(2, requests.size());
        assertEquals(requests.get(0), requests.get(1));
        config.put("maxResponseBytes", 3);
        var limited = sink();
        limited.invoke(row, null);
        var error = assertThrows(IOException.class, () -> limited.snapshotState(null));
        assertTrue(error.getMessage().contains("maxResponseBytes"));
        assertFalse(error.getMessage().contains("private-response"));
        limited.close();
        assertEquals(3, requests.size());
    }

    @Test
    void rejectsIncompatibleBatchKeysAndInvalidLimits() {
        for (var invalid : List.of(config.deepCopy().put("batchSize", 2).put("idempotencyKeyField", "id"),
                config.deepCopy().put("batchSize", 0), config.deepCopy().put("batchSize", 10001),
                config.deepCopy().put("flushIntervalMillis", 0), config.deepCopy().put("maxResponseBytes", -1),
                config.deepCopy().put("retryStatusCodes", "[399]"), config.deepCopy().put("retryStatusCodes", "[600]"),
                config.deepCopy().put("retryStatusCodes", "[429.5]"), config.deepCopy().put("retryStatusCodes", "429"))) {
            assertThrows(IllegalArgumentException.class, () -> HttpSinkConfig.parse(invalid));
        }
    }

    private HttpSinkFunction sink() throws IOException {
        HttpSinkFunction sink = new HttpSinkFunction(HttpSinkConfig.parse(config));
        sink.open(null);
        return sink;
    }
}
